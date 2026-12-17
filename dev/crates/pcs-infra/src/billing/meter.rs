//! Collect only numeric counters and trusted connection facts. No prompt,
//! response text, headers, URLs or provider-defined error messages survive.
use std::{
    sync::{Arc, Mutex, PoisonError},
    time::{SystemTime, UNIX_EPOCH},
};

use crate::presets::ResolvedProvider;
use pcs_core::schema::{ModelSpec, ProviderProtocol};
use reqwest::Url;
use serde::Deserialize;
use serde_json::{json, Value};

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().try_into().unwrap_or(u64::MAX))
}

#[derive(Clone)]
pub(crate) struct Meter(Arc<Mutex<State>>);

struct State {
    protocol: ProviderProtocol,
    site: Option<&'static str>,
    details: Value,
}

#[derive(Deserialize)]
struct Wire {
    usage: Option<Value>,
    #[serde(rename = "usageMetadata")]
    metadata: Option<Value>,
    message: Option<Nested>,
    response: Option<Nested>,
}

#[derive(Deserialize)]
struct Nested {
    usage: Option<Value>,
}

fn site(p: &ResolvedProvider) -> Option<&'static str> {
    let (url, protocol) = match p.preset.as_deref()? {
        "openai" | "openai_responses" => {
            ("https://api.openai.com/v1", ProviderProtocol::OpenAiCompat)
        }
        "anthropic" => ("https://api.anthropic.com/v1", ProviderProtocol::Anthropic),
        "gemini" => (
            "https://generativelanguage.googleapis.com/v1beta",
            ProviderProtocol::Gemini,
        ),
        "deepseek" => (
            "https://api.deepseek.com/v1",
            ProviderProtocol::OpenAiCompat,
        ),
        "openrouter" => (
            "https://openrouter.ai/api/v1",
            ProviderProtocol::OpenAiCompat,
        ),
        "xai" => ("https://api.x.ai/v1", ProviderProtocol::OpenAiCompat),
        "typesafe_jev" => (
            "https://api.typesafe.ai/v1/systemone",
            ProviderProtocol::TypesafeJev,
        ),
        _ => return None,
    };
    (p.endpoint.trim_end_matches('/') == url
        && p.protocol == protocol
        && p.extra_headers.is_empty())
    .then_some(url)
}

impl Meter {
    pub(crate) fn new(binding: Option<(&ResolvedProvider, &ModelSpec)>) -> Self {
        let mut details = json!({"sent":false});
        let mut state = State {
            protocol: ProviderProtocol::Mock,
            site: None,
            details: Value::Null,
        };
        if let Some((p, m)) = binding {
            state.protocol = p.protocol;
            state.site = site(p);
            details["preset"] = json!(p.preset);
            // No arbitrary paths or query strings from configuration in history.
            if m.remote_name.len() <= 192
                && m.remote_name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._:-/@".contains(&b))
            {
                details["remote_model"] = json!(m.remote_name);
            }
        }
        state.details = details;
        Self(Arc::new(Mutex::new(state)))
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn sending(&self) {
        let mut state = self.state();
        state.details["sent"] = json!(true);
        state.details["sent_ms"] = json!(now_ms());
    }

    pub(crate) fn response(&self, url: &Url, status: u16) {
        let mut state = self.state();
        let matched = state.site.is_some_and(|base| {
            url.as_str() == base
                || url
                    .as_str()
                    .strip_prefix(base)
                    .is_some_and(|tail| tail.starts_with('/'))
        });
        state.details["official_endpoint"] = json!(matched);
        state.details["http_status"] = json!(status);
    }

    // Only cumulative snapshots are used. Anthropic splits its input and output
    // across message_start and message_delta, so merge disjoint counters.
    pub(crate) fn capture(&self, bytes: &[u8], stream: bool) {
        let Ok(w) = serde_json::from_slice::<Wire>(bytes) else {
            return;
        };
        let mut s = self.state();
        let u = match s.protocol {
            ProviderProtocol::Gemini => w.metadata,
            ProviderProtocol::Anthropic => w.message.and_then(|m| m.usage).or(w.usage),
            _ => w.usage.or_else(|| w.response.and_then(|r| r.usage)),
        };
        let Some(u) = u.filter(Value::is_object) else {
            return;
        };
        let protocol = s.protocol;
        let d = &mut s.details;
        // A new cumulative snapshot supersedes the previous one, even when
        // the provider stopped supplying a given component. Never splice a
        // cost or token split from an earlier frame onto a later total.
        if stream && protocol != ProviderProtocol::Anthropic && d["stream"] == true {
            if let Some(fields) = d.as_object_mut() {
                fields.retain(|k, _| {
                    matches!(
                        k.as_str(),
                        "preset"
                            | "remote_model"
                            | "sent"
                            | "sent_ms"
                            | "official_endpoint"
                            | "http_status"
                    )
                });
            }
        }
        d["stream"] = json!(stream);
        match protocol {
            ProviderProtocol::Anthropic => anthropic(d, &u),
            ProviderProtocol::Gemini => gemini(d, &u),
            ProviderProtocol::TypesafeJev | ProviderProtocol::OpenAiCompat => compat(d, &u),
            ProviderProtocol::Mock => {}
        }
    }

    pub(crate) fn finish(&self, total: Option<u64>) -> Value {
        let mut d = self.state().details.clone();
        if let Some(n) = total {
            if d["total"].as_u64().is_some_and(|wire| wire != n) {
                d["invalid_usage"] = json!(true);
            }
            d["total"] = json!(n);
        }
        d
    }
}

fn counter(d: &mut Value, key: &str, value: &Value) {
    if let Some(n) = value.as_u64() {
        d[key] = json!(n);
    } else if !value.is_null() {
        d["invalid_usage"] = json!(true);
    }
}

fn compat(d: &mut Value, u: &Value) {
    for (key, paths) in [
        ("input", &["/prompt_tokens", "/input_tokens"][..]),
        ("output", &["/completion_tokens", "/output_tokens"]),
        (
            "cached_input",
            &[
                "/prompt_cache_hit_tokens",
                "/prompt_tokens_details/cached_tokens",
                "/input_tokens_details/cached_tokens",
                "/cached_tokens",
            ],
        ),
        (
            "cache_write",
            &[
                "/prompt_tokens_details/cache_write_tokens",
                "/input_tokens_details/cache_write_tokens",
            ],
        ),
        (
            "reasoning",
            &[
                "/completion_tokens_details/reasoning_tokens",
                "/output_tokens_details/reasoning_tokens",
            ],
        ),
        (
            "audio_input",
            &[
                "/prompt_tokens_details/audio_tokens",
                "/input_tokens_details/audio_tokens",
            ],
        ),
        (
            "audio_output",
            &[
                "/completion_tokens_details/audio_tokens",
                "/output_tokens_details/audio_tokens",
            ],
        ),
        (
            "image_input",
            &[
                "/prompt_tokens_details/image_tokens",
                "/input_tokens_details/image_tokens",
                "/image_tokens",
            ],
        ),
        ("total", &["/total_tokens"]),
    ] {
        let mut values = paths
            .iter()
            .filter_map(|path| u.pointer(path).filter(|v| !v.is_null()));
        if let Some(first) = values.next() {
            if values.any(|v| v != first) {
                d["invalid_usage"] = json!(true);
            }
            counter(d, key, first);
        }
    }
    if !u["prompt_cache_miss_tokens"].is_null() {
        let miss = u["prompt_cache_miss_tokens"].as_u64();
        let input = d["input"].as_u64();
        let hit = d["cached_input"].as_u64();
        if miss.is_none()
            || miss.zip(input).is_some_and(|(m, i)| m > i)
            || hit
                .zip(miss)
                .zip(input)
                .is_some_and(|((h, m), i)| h.checked_add(m) != Some(i))
        {
            d["invalid_usage"] = json!(true);
        }
    }
    if d["official_endpoint"] == true && d["preset"] == "xai" {
        if let Some(ticks) = u["cost_in_usd_ticks"].as_u64() {
            d["cost_in_usd_ticks"] = json!(ticks);
        }
    }
    // OpenRouter's top-level usage.cost is credits actually charged.
    // cost_details.upstream_inference_cost, e.g. on BYOK, is not a debit.
    if d["official_endpoint"] == true && d["preset"] == "openrouter" {
        if let Some(amount) = u["cost"].as_f64().filter(|v| v.is_finite() && *v >= 0.0) {
            d["provider_charge"] = json!(amount);
        }
    }
}

fn anthropic(d: &mut Value, u: &Value) {
    counter(d, "output", &u["output_tokens"]);
    counter(d, "cached_input", &u["cache_read_input_tokens"]);
    counter(d, "cache_write", &u["cache_creation_input_tokens"]);
    counter(
        d,
        "cache_write_1h",
        &u["cache_creation"]["ephemeral_1h_input_tokens"],
    );
    counter(
        d,
        "cache_write_5m",
        &u["cache_creation"]["ephemeral_5m_input_tokens"],
    );
    if let Some(n) = u["input_tokens"].as_u64() {
        let input = n
            .checked_add(d["cached_input"].as_u64().unwrap_or_default())
            .and_then(|n| n.checked_add(d["cache_write"].as_u64().unwrap_or_default()));
        if let Some(n) = input {
            d["input"] = json!(n);
        } else {
            d["invalid_usage"] = json!(true);
        }
    } else if !u["input_tokens"].is_null() {
        d["invalid_usage"] = json!(true);
    }
}

fn gemini(d: &mut Value, u: &Value) {
    counter(d, "input", &u["promptTokenCount"]);
    counter(d, "cached_input", &u["cachedContentTokenCount"]);
    counter(d, "total", &u["totalTokenCount"]);
    counter(d, "reasoning", &u["thoughtsTokenCount"]);
    if let Some(candidates) = u["candidatesTokenCount"].as_u64() {
        let output = candidates.checked_add(d["reasoning"].as_u64().unwrap_or_default());
        if let Some(n) = output {
            d["output"] = json!(n);
        } else {
            d["invalid_usage"] = json!(true);
        }
    }
    for (array, modality, key) in [
        ("promptTokensDetails", "AUDIO", "audio_input"),
        ("promptTokensDetails", "IMAGE", "image_input"),
        ("promptTokensDetails", "VIDEO", "video_input"),
        ("candidatesTokensDetails", "AUDIO", "audio_output"),
    ] {
        if let Some(entry) = u[array]
            .as_array()
            .and_then(|a| a.iter().find(|e| e["modality"] == modality))
        {
            counter(d, key, &entry["tokenCount"]);
        }
    }
}
