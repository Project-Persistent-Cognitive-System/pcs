use super::*;
use crate::presets::{preset_metadata, resolve_provider};
use pcs_core::schema::{ModelSpec, ProviderSpec};

type Test = Result<(), Box<dyn std::error::Error>>;

fn sheet(prices: Value) -> Value {
    json!({"revision":12,"rates":[{"provider_id":"p","model_id":"m","currency":"CNY","version":"v1","prices":prices}]})
}

fn attempt(details: Value) -> Value {
    json!({"provider_id":"p","model_id":"m","protocol":"open_ai_compat","usage_details":details,"ok":true})
}

fn approx(value: &Value, expected: f64) {
    assert!(
        value.as_f64().is_some_and(|v| (v - expected).abs() < 1e-12),
        "{value} != {expected}"
    );
}

fn meter(preset: &str, url: &str) -> Result<Meter, Box<dyn std::error::Error>> {
    let spec: ProviderSpec = serde_json::from_value(json!({"id":"p","preset":preset}))?;
    let provider = resolve_provider(&spec)?;
    let model: ModelSpec = serde_json::from_value(
        json!({"id":"m","provider":"p","remote_name":"jev-latest","capabilities":["text"]}),
    )?;
    let meter = Meter::new(Some((&provider, &model)));
    meter.sending();
    meter.response(&reqwest::Url::parse(url)?, 200);
    Ok(meter)
}

#[test]
fn support_covers_every_preset_exactly_once() {
    let actual = support();
    let listed = actual
        .as_array()
        .into_iter()
        .flatten()
        .map(|p| p["preset"].clone())
        .collect::<Vec<_>>();
    let expected = preset_metadata()
        .iter()
        .map(|p| p["id"].clone())
        .collect::<Vec<_>>();
    assert_eq!(listed.len(), 20);
    assert_eq!(listed, expected);
}

#[test]
fn validate_rejects_ambiguous_or_unsafe_tariffs() {
    assert_eq!(validate_rates(&defaults()), Ok(()));
    for p in [
        json!({}),
        json!({"foo":1}),
        json!({"input":-0.2}),
        json!({"output":null}),
        json!({"input":1e24}),
    ] {
        assert_eq!(validate_rates(&sheet(p)), Err(422));
    }
    let mut s = sheet(json!({"input":0,"output":1.75}));
    assert_eq!(validate_rates(&s), Ok(()));
    let r = s["rates"][0].clone();
    s["rates"] = json!([r, r]);
    assert_eq!(validate_rates(&s), Err(422));
    let mut s = sheet(json!({"input":1}));
    s["rates"][0]["tiers"] = json!([{"above_input_tokens":100,"prices":{"input":2}},{"above_input_tokens":100,"prices":{"input":3}}]);
    assert_eq!(validate_rates(&s), Err(422));
}

#[test]
fn custom_tier_uses_all_input_and_no_unit_is_billed_twice() {
    let mut s = sheet(json!({"input":1,"output":2}));
    s["rates"][0]["tiers"] = json!([{"above_input_tokens":100,"prices":{
        "input":2,"output":4,"reasoning":8,"audio_output":7,"cached_input":0.5,"cache_write":3
    }}]);
    assert_eq!(validate_rates(&s), Ok(()));
    let a = attempt(json!({"input":100,"output":5}));
    approx(&rate(&a, &s)["cost"]["amount"], 110e-6);
    let b = attempt(
        json!({"input":101,"output":12,"total":113,"cached_input":10,"cache_write":1,"reasoning":3,"audio_output":2}),
    );
    let row = rate(&b, &s);
    approx(
        &row["cost"]["amount"],
        (180.0 + 5.0 + 3.0 + 28.0 + 24.0 + 14.0) * 1e-6,
    );
    assert_eq!(row["cost"]["above_input_tokens"], 100);
    assert_eq!(row["cost"]["rate_revision"], 12);
    assert_eq!(row["cost"]["source"], "custom");
}

#[test]
fn missing_or_inconsistent_evidence_never_becomes_a_complete_bill() {
    let s = sheet(json!({"input":1,"output":2,"cached_input":0.5}));
    for d in [
        json!({"input":10,"output":2}),
        json!({"total":12}),
        json!({"input":10,"output":2,"cached_input":12}),
        json!({"input":10,"output":2,"total":15,"cached_input":3}),
        json!({"input":10,"output":2,"audio_input":5,"cached_input":3}),
        json!({"input":10,"output":2,"reasoning":1,"cached_input":0}),
    ] {
        let r = rate(&attempt(d), &s);
        assert!(r["cost"]["amount"].is_null());
    }
    let duration = sheet(json!({"audio_seconds":0.05}));
    let replay = attempt(json!({"offline":true,"plugin":true,"audio_seconds":30.0}));
    assert_eq!(rate(&replay, &duration)["cost"]["coverage"], "offline");
    let voice = attempt(
        json!({"plugin":true,"audio_seconds":1.5,"preset":"openrouter","provider_charge":99,"official_endpoint":true}),
    );
    let r = rate(&voice, &duration);
    assert_eq!(r["cost"]["source"], "plugin");
    approx(&r["cost"]["amount"], 0.075);
}

#[test]
fn provider_charge_verified_endpoint_overrides_user_price_and_is_not_leaked() -> Test {
    let tariff = sheet(json!({"input":1,"output":1}));
    for (preset, url, cost) in [
        (
            "openrouter",
            "https://openrouter.ai/api/v1/chat/completions",
            0.8,
        ),
        ("xai", "https://api.x.ai/v1/responses", 0.0037756),
        ("xai", "https://api.x.ai.invalid/v1/responses", 0.000003),
        (
            "openrouter",
            "https://openrouter.ai/api/v11/other",
            0.000003,
        ),
    ] {
        let meter = meter(preset, url)?;
        meter.capture(br#"{"usage":{"prompt_tokens":1,"completion_tokens":2,"cost_in_usd_ticks":37756000,"cost":0.8,"cost_details":{"upstream_inference_cost":14},"key":"never-retain"},"content":"never-retain"}"#,false);
        let d = meter.finish(Some(3));
        assert!(!d.to_string().contains("never-retain"));
        let r = rate(&attempt(d.clone()), &tariff);
        approx(&r["cost"]["amount"], cost);
        assert_eq!(
            r["cost"]["source"],
            if d["official_endpoint"] == true {
                "provider"
            } else {
                "custom"
            }
        );
    }
    Ok(())
}

#[test]
fn jev_total_without_split_remains_unknown() -> Test {
    let m = meter("typesafe_jev", "https://api.typesafe.ai/v1/systemone")?;
    m.capture(br#"{"usage_tokens":1020}"#, false);
    assert_eq!(
        rate(&attempt(m.finish(Some(1020))), &defaults())["cost"]["coverage"],
        "unknown"
    );
    m.capture(
        br#"{"usage":{"input_tokens":1000,"output_tokens":20}}"#,
        false,
    );
    let r = rate(&attempt(m.finish(Some(1020))), &defaults());
    approx(&r["cost"]["amount"], 0.000042);
    assert_eq!(r["cost"]["source"], "official");
    Ok(())
}

#[test]
fn anthropic_split_stream_preserves_cache_writes_and_final_totals() -> Test {
    let m = meter("anthropic", "https://api.anthropic.com/v1/messages")?;
    m.capture(br#"{"message":{"usage":{"input_tokens":8,"cache_read_input_tokens":5,"cache_creation_input_tokens":4,"cache_creation":{"ephemeral_1h_input_tokens":3,"ephemeral_5m_input_tokens":1}}}}"#,true);
    m.capture(br#"{"usage":{"output_tokens":4}}"#, true);
    m.capture(br#"{"usage":{"output_tokens":9}}"#, true);
    let mut d = m.finish(Some(26));
    d["remote_model"] = json!("claude-haiku-4-5");
    let a = attempt(d);
    approx(
        &rate(&a, &defaults())["cost"]["amount"],
        (8.0 + 0.5 + 6.0 + 1.25 + 45.0) * 1e-6,
    );
    let mut canceled = a;
    canceled["ok"] = json!(false);
    assert!(rate(&canceled, &defaults())["cost"]["amount"].is_null());
    Ok(())
}

#[test]
fn gemini_audio_and_thinking_are_subsets_of_input_and_output() -> Test {
    let m = meter(
        "gemini",
        "https://generativelanguage.googleapis.com/v1beta/models/x",
    )?;
    m.capture(br#"{"usageMetadata":{"promptTokenCount":100,"candidatesTokenCount":50,"thoughtsTokenCount":5,"totalTokenCount":155,"promptTokensDetails":[{"modality":"AUDIO","tokenCount":60}]}}"#,false);
    let mut d = m.finish(Some(155));
    d["remote_model"] = json!("gemini-2.5-flash-lite");
    approx(
        &rate(&attempt(d), &defaults())["cost"]["amount"],
        (40.0 * 0.1 + 60.0 * 0.3 + 55.0 * 0.4) * 1e-6,
    );
    Ok(())
}

#[test]
fn deepseek_clock_boundaries_and_currency_coverage() {
    let mut summary = Summary::default();
    for (day, hour, mult) in [
        (20802, 1, 1.0),
        (20802, 4, 0.5),
        (20806, 6, 0.5),
        (20819, 6, 0.5),
    ] {
        let d = json!({"preset":"deepseek","remote_model":"deepseek-flash","official_endpoint":true,"sent_ms":(day as u64*24+hour as u64)*3600000,"input":200,"cached_input":100,"output":10});
        let r = rate(&attempt(d), &defaults());
        approx(&r["cost"]["amount"], 42.6e-6 * mult);
        summary.push(&r);
    }
    let custom = rate(
        &attempt(json!({"input":1,"output":1})),
        &sheet(json!({"input":1,"output":2})),
    );
    summary.push(&custom);
    summary.push(&rate(&attempt(json!({"total":1})), &defaults()));
    summary.push(&rate(&json!({"protocol":"mock"}), &defaults()));
    let summary = summary.finish();
    assert_eq!(summary["attempts"], 7);
    assert_eq!(summary["unknown"], 1);
    assert_eq!(summary["offline"], 1);
    assert_eq!(summary["priced"], 5);
    approx(&summary["totals"]["USD"], 42.6e-6 * 2.5);
    approx(&summary["totals"]["CNY"], 3e-6);
}

#[test]
fn intermediate_sse_amount_does_not_survive_cancellation_or_new_snapshot() -> Test {
    let m = meter(
        "openrouter",
        "https://openrouter.ai/api/v1/chat/completions",
    )?;
    m.capture(
        br#"{"usage":{"prompt_tokens":2,"completion_tokens":3,"cost":0.1}}"#,
        true,
    );
    let mut canceled = attempt(m.finish(Some(5)));
    canceled["ok"] = json!(false);
    assert!(rate(&canceled, &defaults())["cost"]["amount"].is_null());
    m.capture(br#"{"usage":{"total_tokens":10}}"#, true);
    let latest = m.finish(Some(10));
    assert!(latest["provider_charge"].is_null());
    assert!(latest["output"].is_null());
    assert_eq!(latest["official_endpoint"], true);
    assert_eq!(latest["total"], 10);
    Ok(())
}

#[test]
fn cache_uses_weighted_provider_receipts_even_without_a_tariff() -> Test {
    let mut summary = Summary::default();
    let mut push = |protocol: &str, kind: &str, d: Value| {
        let row = json!({"protocol":protocol,"model_kind":kind,
            "task_role":"attention_judge","usage_details":d,"ok":true});
        summary.push(&rate(&row, &defaults()));
    };
    let openai = meter("openai", "https://api.openai.com/v1/responses")?;
    openai.capture(br#"{"response":{"usage":{"input_tokens":80,"input_tokens_details":{"cached_tokens":40},"output_tokens":3}}}"#, true);
    push("open_ai_compat", "chat", openai.finish(Some(83)));
    let claude = meter("anthropic", "https://api.anthropic.com/v1/messages")?;
    let malformed = meter("anthropic", "https://api.anthropic.com/v1/messages")?;
    malformed.capture(br#"{"usage":{"input_tokens":"8","cache_read_input_tokens":5,"cache_creation_input_tokens":4}}"#, false);
    assert_eq!(malformed.finish(None)["invalid_usage"], true);
    claude.capture(br#"{"message":{"usage":{"input_tokens":8,"cache_read_input_tokens":5,"cache_creation_input_tokens":4}}}"#, true);
    claude.capture(br#"{"usage":{"output_tokens":2}}"#, true);
    push("anthropic", "chat", claude.finish(Some(19)));
    let gemini = meter(
        "gemini",
        "https://generativelanguage.googleapis.com/v1beta/models/x",
    )?;
    gemini.capture(
        br#"{"usageMetadata":{"promptTokenCount":3,"cachedContentTokenCount":0}}"#,
        false,
    );
    push("gemini", "chat", gemini.finish(None));
    let jev = meter("typesafe_jev", "https://api.typesafe.ai/v1/systemone")?;
    push("typesafe_jev", "judge", jev.finish(Some(30)));
    jev.capture(br#"{"usage":{"input_tokens":8,"cached_tokens":0}}"#, false);
    push("typesafe_jev", "judge", jev.finish(None));
    for (protocol, kind) in [
        ("mock", "judge"),
        ("plugin", "chat"),
        ("open_ai_compat", "embedding"),
    ] {
        push(protocol, kind, openai.finish(Some(83)));
    }
    push("open_ai_compat", "chat", json!({"sent":false}));
    let cache = summary.finish()["cache"].clone();
    assert_eq!(
        cache["llm"],
        json!({"attempts":3,"reported":3,"input":100,"cached_input":45,"hit_ratio":0.45})
    );
    assert_eq!(
        cache["jev"],
        json!({"attempts":2,"reported":1,"input":8,"cached_input":0,"hit_ratio":0.0})
    );
    Ok(())
}

#[test]
fn missing_contradictory_and_interrupted_usage_is_never_a_cache_miss() -> Test {
    let mut summary = Summary::default();
    let mut row = json!({"protocol":"open_ai_compat","model_kind":"chat","ok":true});
    for usage in [
        json!({"prompt_tokens":10}),
        json!({"prompt_tokens":0,"cached_tokens":0}),
        json!({"prompt_tokens":10,"cached_tokens":11}),
        json!({"prompt_tokens":10,"cached_tokens":4,"prompt_tokens_details":{"cache_write_tokens":7}}),
        json!({"prompt_tokens":10,"cached_tokens":4,"completion_tokens":4,"total_tokens":13}),
        json!({"prompt_tokens":10,"cached_tokens":4,"prompt_cache_hit_tokens":3}),
        json!({"prompt_tokens":10,"cached_tokens":4,"prompt_cache_miss_tokens":"6"}),
        json!({"prompt_tokens":10,"cached_tokens":4,"prompt_cache_miss_tokens":5}),
        json!({"prompt_tokens":10,"cached_tokens":4,"total_tokens":9}),
    ] {
        let m = meter("deepseek", "https://api.deepseek.com/v1/chat/completions")?;
        m.capture(&serde_json::to_vec(&json!({"usage":usage}))?, false);
        row["usage_details"] = m.finish(None);
        summary.push(&row);
    }
    let m = meter("deepseek", "https://api.deepseek.com/v1/chat/completions")?;
    m.capture(br#"{"usage":{"prompt_tokens":10,"prompt_cache_hit_tokens":4,"prompt_cache_miss_tokens":6,"total_tokens":12}}"#, true);
    row["usage_details"] = m.finish(Some(13));
    summary.push(&row);
    row["ok"] = json!(false);
    row["usage_details"] = m.finish(Some(12));
    summary.push(&row);
    row["ok"] = json!(true);
    m.capture(br#"{"usage":{"total_tokens":12}}"#, true);
    row["usage_details"] = m.finish(Some(12));
    summary.push(&row);
    assert_eq!(
        summary.finish()["cache"]["llm"],
        json!({
            "attempts":12,"reported":0,"input":0,"cached_input":0,"hit_ratio":null
        })
    );
    Ok(())
}
