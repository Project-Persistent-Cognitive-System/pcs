//! Per-physical-attempt accounting. Call rate once, at ingestion. Querying
//! historical rows never consults the current tariff.
mod meter;
mod official;

pub(crate) use meter::{now_ms, Meter};
pub use official::support;

use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

/// No implicit per-installation overrides. Published estimates live separately.
pub fn defaults() -> Value {
    json!({"revision":0,"rates":[]})
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sheet {
    revision: u64,
    rates: Vec<Rate>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rate {
    provider_id: String,
    model_id: String,
    currency: String,
    version: String,
    prices: BTreeMap<String, f64>,
    #[serde(default)]
    tiers: Vec<Tier>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Tier {
    above_input_tokens: u64,
    prices: BTreeMap<String, f64>,
}

fn valid_prices(p: &BTreeMap<String, f64>) -> bool {
    !p.is_empty()
        && p.iter().all(|(k, n)| {
            matches!(
                k.as_str(),
                "input"
                    | "output"
                    | "cached_input"
                    | "cache_write"
                    | "cache_write_1h"
                    | "reasoning"
                    | "audio_input"
                    | "audio_output"
                    | "image_input"
                    | "video_input"
                    | "audio_seconds"
            ) && n.is_finite()
                && (0.0..=1e9).contains(n)
        })
}

pub fn validate_rates(body: &Value) -> Result<(), u16> {
    let sheet = serde_json::from_value::<Sheet>(body.clone()).map_err(|_| 422u16)?;
    if sheet.rates.len() > 256 || sheet.revision >= 9_007_199_254_740_991 {
        return Err(422);
    }
    let mut seen = BTreeSet::new();
    for r in &sheet.rates {
        if [&r.provider_id, &r.model_id, &r.version].iter().any(|v| {
            v.is_empty()
                || v.trim() != v.as_str()
                || v.len() > 192
                || v.chars().any(char::is_control)
        }) || r.currency.len() != 3
            || !r.currency.bytes().all(|c| c.is_ascii_uppercase())
            || !seen.insert((&r.provider_id, &r.model_id))
            || !valid_prices(&r.prices)
            || r.tiers.len() > 16
        {
            return Err(422);
        }
        let mut last = None;
        for t in &r.tiers {
            if last.is_some_and(|n| n >= t.above_input_tokens)
                || t.above_input_tokens > 9_007_199_254_740_991
                || !valid_prices(&t.prices)
            {
                return Err(422);
            }
            last = Some(t.above_input_tokens);
        }
    }
    Ok(())
}

fn unknown(reason: &str) -> Value {
    json!({"source":"unknown","coverage":"unknown","amount":null,"currency":null,
        "version":null,"breakdown":[],"reason":reason})
}

fn cost(a: &Value, sheet: &Value) -> Value {
    let d = &a["usage_details"];
    let plugin = a["protocol"] == "plugin" || d["plugin"] == true;
    if a["protocol"] == "mock" || d["offline"] == true {
        return json!({"source":"offline","coverage":"offline","amount":null,"currency":null,"version":null,"breakdown":[]});
    }
    if d["sent"] == false {
        return unknown("not_dispatched");
    }
    // An intermediate streaming snapshot is not evidence of a final debit.
    if d["stream"] == true && a["ok"] != true {
        return unknown("incomplete_stream");
    }
    if !plugin && d["official_endpoint"] == true && d["preset"] == "xai" {
        if let Some(ticks) = d["cost_in_usd_ticks"].as_u64() {
            let amount = ticks as f64 / 10_000_000_000.0;
            return json!({"amount":amount,"currency":"USD","version":"xai/usage.cost_in_usd_ticks",
                "source":"provider","coverage":"full","breakdown":[{"key":"provider_charge","ticks":ticks,"amount":amount}]});
        }
    }
    if !plugin && d["official_endpoint"] == true && d["preset"] == "openrouter" {
        if let Some(n) = d["provider_charge"]
            .as_f64()
            .filter(|v| v.is_finite() && *v >= 0.0)
        {
            return json!({"amount":n,"currency":"USD","version":"openrouter/usage.cost",
                "source":"provider","coverage":"full","breakdown":[{"key":"provider_charge","amount":n}]});
        }
    }
    if d["invalid_usage"] == true {
        return unknown("incomplete_usage");
    }
    let rate = sheet["rates"].as_array().and_then(|rates| {
        rates
            .iter()
            .find(|r| r["provider_id"] == a["provider_id"] && r["model_id"] == a["model_id"])
    });
    let (source, rule) = if let Some(rule) = rate {
        (if plugin { "plugin" } else { "custom" }, rule.clone())
    } else if !plugin && d["official_endpoint"] == true {
        let Some(rule) = official::lookup(d) else {
            return unknown("no_verified_rate");
        };
        ("official", rule)
    } else {
        return unknown("no_rate");
    };
    let mut prices = &rule["prices"];
    let mut floor = None;
    if let Some(tiers) = rule["tiers"].as_array().filter(|t| !t.is_empty()) {
        let Some(input) = d["input"].as_u64() else {
            return unknown("missing_tier_input");
        };
        for t in tiers {
            if let Some(n) = t["above_input_tokens"].as_u64().filter(|&n| input > n) {
                prices = &t["prices"];
                floor = Some(n);
            }
        }
    }
    let mut estimate = Estimate::default();
    if prices.get("audio_seconds").is_some() {
        if let Some(n) = d["audio_seconds"]
            .as_f64()
            .filter(|n| n.is_finite() && *n >= 0.0)
        {
            estimate.add(prices, "audio_seconds", n);
        } else {
            estimate.missing.insert("audio_seconds");
        }
    }
    let duration_only =
        prices.get("audio_seconds").is_some() && prices.as_object().is_some_and(|p| p.len() == 1);
    if !duration_only {
        if let Err(reason) = estimate.tokens(a, prices) {
            return unknown(reason);
        }
    }
    let complete =
        estimate.missing.is_empty() && !estimate.lines.is_empty() && estimate.total.is_finite();
    json!({"source":source,"coverage":if complete{"full"}else if estimate.lines.is_empty(){"unknown"}else{"partial"},
        "version":rule["version"],"currency":rule["currency"],"amount":complete.then_some(estimate.total),
        "breakdown":estimate.lines,"missing":estimate.missing,"above_input_tokens":floor,
        "rate_revision":if source=="official"{Value::Null}else{sheet["revision"].clone()}})
}

#[derive(Default)]
struct Estimate {
    lines: Vec<Value>,
    total: f64,
    missing: BTreeSet<&'static str>,
}

impl Estimate {
    fn add(&mut self, p: &Value, key: &'static str, quantity: f64) {
        let Some(price) = p[key].as_f64().filter(|n| n.is_finite() && *n >= 0.0) else {
            self.missing.insert(key);
            return;
        };
        let amount = quantity * price
            / if key == "audio_seconds" {
                1.0
            } else {
                1_000_000.0
            };
        self.total += amount;
        self.lines
            .push(json!({"key":key,"quantity":quantity,"price":price,"amount":amount}));
    }

    // Input/output totals already contain subcategories. Never add a second
    // charge for cached, audio or reasoning tokens on top of those totals.
    fn tokens(&mut self, a: &Value, p: &Value) -> Result<(), &'static str> {
        let d = &a["usage_details"];
        let input = d["input"].as_u64();
        let embedding = a["model_kind"] == "embedding";
        let output = d["output"].as_u64().or(embedding.then_some(0));
        let value = |k: &str| d[k].as_u64().unwrap_or_default();
        check_totals(d, output)?;
        if let Some(i) = input {
            let cache = value("cached_input");
            let writes = value("cache_write");
            let one_hour = value("cache_write_1h");
            // With no cache partition by modality a discounted audio/image
            // subset may overlap cache reads. Never guess their intersection.
            if cache > 0
                && ["audio_input", "image_input", "video_input"]
                    .iter()
                    .any(|k| value(k) > 0)
            {
                return Err("overlapping_modalities");
            }
            if p.get("cached_input").is_some()
                && d.get("cached_input").is_none()
                && d["preset"] != "gemini"
                && d["preset"] != "anthropic"
                && i > 0
            {
                self.missing.insert("cached_input");
            }
            let mut rest = i;
            for (key, n) in [
                ("cached_input", cache),
                ("cache_write", writes - one_hour),
                ("cache_write_1h", one_hour),
                ("audio_input", value("audio_input")),
                ("image_input", value("image_input")),
                ("video_input", value("video_input")),
            ] {
                if n != 0 {
                    rest = rest.checked_sub(n).ok_or("inconsistent_input")?;
                    self.add(p, key, n as f64);
                }
            }
            if rest > 0 || i == 0 {
                self.add(p, "input", rest as f64);
            }
        } else {
            self.missing.insert("input");
        }
        if let Some(o) = output {
            if embedding && o > 0 {
                return Err("unexpected_output");
            }
            let mut rest = o;
            for key in ["audio_output", "reasoning"] {
                let n = value(key);
                if n != 0 {
                    rest = rest.checked_sub(n).ok_or("inconsistent_output")?;
                    self.add(p, key, n as f64);
                }
            }
            if rest > 0 {
                self.add(p, "output", rest as f64);
            }
        } else {
            self.missing.insert("output");
        }
        Ok(())
    }
}

/// Input is a host-created flat attempt. The IPC shape must not be merged
/// into this object; plugin units enter only through the plugin projection.
pub fn rate(attempt: &Value, rates: &Value) -> Value {
    if !attempt.is_object() {
        return Value::Null;
    }
    let mut row = attempt.clone();
    row["cost"] = cost(attempt, rates);
    row
}

/// A cache read and a cache write are disjoint parts of the input. The same
/// arithmetic applies when a receipt has no tariff, or a provider billed it.
fn check_totals(d: &Value, output: Option<u64>) -> Result<(), &'static str> {
    let Some(input) = d["input"].as_u64() else {
        return Ok(());
    };
    if let Some(total) = d["total"].as_u64() {
        if total < input || output.is_some_and(|o| input.checked_add(o) != Some(total)) {
            return Err("inconsistent_total");
        }
    }
    let count = |k: &str| d[k].as_u64().unwrap_or_default();
    let writes = count("cache_write");
    let hour = count("cache_write_1h");
    if hour > writes
        || (d.get("cache_write_5m").is_some()
            && hour.checked_add(count("cache_write_5m")) != Some(writes))
        || writes > input
        || count("cached_input") > input - writes
    {
        return Err("inconsistent_cache");
    }
    Ok(())
}

#[derive(Default)]
struct CacheUsage {
    attempts: u64,
    reported: u64,
    input: u128,
    cached: u128,
}

impl CacheUsage {
    fn push(&mut self, row: &Value) {
        self.attempts += 1;
        let d = &row["usage_details"];
        let (Some(input), Some(cached)) = (d["input"].as_u64(), d["cached_input"].as_u64()) else {
            return;
        };
        // A missing split is not a miss. A canceled stream may have emitted
        // cumulative counters before the final usage frame.
        if input == 0
            || row["ok"] != true
            || !matches!(d["http_status"].as_u64(), Some(200..=299))
            || d["invalid_usage"] == true
            // Anthropic's input total depends on the separately billed write.
            || (row["protocol"] == "anthropic" && d["cache_write"].as_u64().is_none())
            || check_totals(d, d["output"].as_u64()).is_err()
        {
            return;
        }
        self.reported += 1;
        self.input += u128::from(input);
        self.cached += u128::from(cached);
    }

    fn finish(self) -> Value {
        // Do not wrap a large aggregate or turn missing evidence into 0%.
        let ratio = (self.input > 0).then(|| self.cached as f64 / self.input as f64);
        json!({"attempts":self.attempts,"reported":self.reported,
            "input":u64::try_from(self.input).ok(),"cached_input":u64::try_from(self.cached).ok(),
            "hit_ratio":ratio})
    }
}

#[derive(Default)]
pub struct Summary {
    llm: CacheUsage,
    jev: CacheUsage,
    attempts: u64,
    priced: u64,
    offline: u64,
    totals: BTreeMap<String, f64>,
    provider: BTreeMap<String, f64>,
    estimates: BTreeMap<String, f64>,
    plugin: BTreeMap<String, f64>,
}

impl Summary {
    pub fn push(&mut self, row: &Value) {
        self.attempts += 1;
        let d = &row["usage_details"];
        if d["sent"] == true && d["offline"] != true && d["plugin"] != true {
            // A judge task routed through a chat model is still an LLM call.
            match (row["protocol"].as_str(), row["model_kind"].as_str()) {
                (Some("typesafe_jev"), _) => self.jev.push(row),
                (Some("open_ai_compat" | "anthropic" | "gemini"), Some("chat")) => {
                    self.llm.push(row);
                }
                _ => {}
            }
        }
        let c = &row["cost"];
        if c["coverage"] == "offline" {
            self.offline += 1;
            return;
        }
        if c["coverage"] != "full" {
            return;
        }
        if let (Some(currency), Some(amount)) = (c["currency"].as_str(), c["amount"].as_f64()) {
            let class = match c["source"].as_str() {
                Some("provider") => &mut self.provider,
                Some("plugin") => &mut self.plugin,
                Some("custom" | "official") => &mut self.estimates,
                _ => return,
            };
            self.priced += 1;
            *class.entry(currency.into()).or_default() += amount;
            *self.totals.entry(currency.into()).or_default() += amount;
        }
    }
    pub fn finish(self) -> Value {
        json!({"attempts":self.attempts,"priced":self.priced,"unknown":self.attempts-self.priced-self.offline,
            "offline":self.offline,"totals":self.totals,"provider_totals":self.provider,
            "estimated_totals":self.estimates,"plugin_totals":self.plugin,
            "cache":{"llm":self.llm.finish(),"jev":self.jev.finish()}})
    }
}

#[cfg(test)]
mod tests;
