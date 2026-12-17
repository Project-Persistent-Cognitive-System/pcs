//! Google Gemini native REST & SSE adapter with schema sanitization and Embeddings.

use std::time::Duration;

use eventsource_stream::Event;
use pcs_core::{
    error::PcsError,
    ports::{GenerationOutput, GeneratorInput, SegmentStream},
    schema::{ModelSpec, QoSClass},
};
use reqwest::Client;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::{
    presets::ResolvedProvider,
    protocols::{
        build_url, inference, into_segment_stream, parse_wire_turns, post_with_provider,
        push_turn_block, run_request, validate_vector, GenerationOptions, SseDecoder, StreamStep,
        UsageReporter, HISTORY_PREAMBLE,
    },
    qos_limiter::TieredQoSLimiter,
};

fn sanitize_gemini_schema(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut clean = Map::new();
            for (k, v) in map {
                if matches!(k.as_str(), "$schema" | "additionalProperties" | "default") {
                    continue;
                }
                clean.insert(k.clone(), sanitize_gemini_schema(v));
            }
            if clean.contains_key("properties") && !clean.contains_key("type") {
                clean.insert("type".into(), json!("object"));
            }
            Value::Object(clean)
        }
        Value::Array(items) => Value::Array(items.iter().map(sanitize_gemini_schema).collect()),
        other => other.clone(),
    }
}

pub(super) fn build_body(options: GenerationOptions, input: &GeneratorInput<'_>) -> Value {
    let mut map = Map::new();
    let mut contents = Vec::new();
    match input.segments {
        Some(seg) => {
            if !seg.persona.is_empty() {
                map.insert(
                    "systemInstruction".into(),
                    json!({"parts": [{"text": seg.persona}]}),
                );
            }
            if let Some(turns) = parse_wire_turns(seg.frozen_turns) {
                for (index, turn) in turns.into_iter().enumerate() {
                    let (role, content) = turn.into_message("model");
                    if index == 0 && role == "model" {
                        push_turn_block(&mut contents, "user", json!({"text": HISTORY_PREAMBLE}));
                    }
                    push_turn_block(&mut contents, role, json!({"text": content}));
                }
                push_turn_block(&mut contents, "user", json!({"text": seg.ephemeral_tail}));
            } else {
                if !seg.frozen_turns.is_empty() {
                    push_turn_block(&mut contents, "user", json!({"text": seg.frozen_turns}));
                }
                if !seg.ephemeral_tail.is_empty() {
                    push_turn_block(&mut contents, "user", json!({"text": seg.ephemeral_tail}));
                }
            }
        }
        None => push_turn_block(&mut contents, "user", json!({"text": input.prompt})),
    }
    map.insert(
        "contents".into(),
        Value::Array(
            contents
                .into_iter()
                .map(|(role, parts)| json!({"role": role, "parts": parts}))
                .collect(),
        ),
    );
    let mut gen_cfg = Map::new();
    if let Some(temp) = options.temperature {
        gen_cfg.insert("temperature".into(), json!(temp));
    }
    if let Some(max_tokens) = options.max_output_tokens {
        gen_cfg.insert("maxOutputTokens".into(), json!(max_tokens));
    }
    if let Some(schema) = input.response_schema {
        gen_cfg.insert("responseMimeType".into(), json!("application/json"));
        gen_cfg.insert("responseSchema".into(), sanitize_gemini_schema(schema));
    }
    if !gen_cfg.is_empty() {
        map.insert("generationConfig".into(), Value::Object(gen_cfg));
    }
    Value::Object(map)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GeminiResponse {
    #[serde(default)]
    candidates: Vec<GeminiCandidate>,
    #[serde(default)]
    usage_metadata: Option<GeminiUsage>,
    #[serde(default)]
    error: Option<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GeminiCandidate {
    content: Option<GeminiContent>,
    finish_reason: Option<String>,
}

#[derive(Deserialize)]
struct GeminiContent {
    #[serde(default)]
    parts: Vec<GeminiPart>,
}

#[derive(Deserialize)]
struct GeminiPart {
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    thought: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GeminiUsage {
    #[serde(default)]
    total_token_count: u64,
}

fn extract_text(candidates: Vec<GeminiCandidate>) -> (String, bool) {
    let mut text = String::new();
    let mut finished = false;
    if let Some(candidate) = candidates.into_iter().next() {
        finished = candidate.finish_reason.is_some();
        if let Some(content) = candidate.content {
            for part in content.parts {
                if !part.thought {
                    if let Some(piece) = part.text {
                        text.push_str(&piece);
                    }
                }
            }
        }
    }
    (text, finished)
}

#[derive(Default)]
struct GeminiSseDecoder;

impl SseDecoder for GeminiSseDecoder {
    fn decode(&mut self, event: Event) -> Result<StreamStep, PcsError> {
        if event.data.trim().is_empty() || event.data.trim() == "[DONE]" {
            return Ok(StreamStep {
                done: event.data.trim() == "[DONE]",
                ..Default::default()
            });
        }
        let chunk = serde_json::from_str::<GeminiResponse>(&event.data)
            .map_err(|_| inference("invalid gemini SSE payload", false))?;
        if chunk.error.is_some() {
            return Err(inference("gemini stream returned an error", false));
        }
        let usage_tokens = chunk.usage_metadata.map(|u| u.total_token_count);
        let (text, finished) = extract_text(chunk.candidates);
        Ok(StreamStep {
            text: (!text.is_empty()).then_some(text),
            finished,
            done: false,
            usage_tokens,
        })
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn generate(
    client: &Client,
    provider: &ResolvedProvider,
    model: &ModelSpec,
    options: GenerationOptions,
    input: &GeneratorInput<'_>,
    key: Option<&str>,
    qos: QoSClass,
    limiter: &TieredQoSLimiter,
    usage: &UsageReporter,
    cancel: CancellationToken,
) -> Result<GenerationOutput, PcsError> {
    let action = format!("{}:generateContent", model.remote_name);
    let url = build_url(&provider.endpoint, &["models", &action], &[])?;
    let body = build_body(options, input);
    let permit = limiter.acquire(qos, &cancel).await?;
    let response = run_request(&permit, &cancel, async {
        let response = usage
            .send(post_with_provider(client, url, provider, key)?.json(&body))
            .await?;
        usage.decode::<GeminiResponse>(response).await
    })
    .await?;
    drop(permit);
    if response.error.is_some() {
        return Err(inference("gemini returned an error response", false));
    }
    let total = response.usage_metadata.map(|u| u.total_token_count);
    usage.record(total);
    let (text, _) = extract_text(response.candidates);
    if text.is_empty() {
        return Err(inference("gemini response has no text content", false));
    }
    Ok(GenerationOutput {
        text,
        usage_tokens: total.unwrap_or(0),
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn stream(
    client: &Client,
    provider: &ResolvedProvider,
    model: &ModelSpec,
    options: GenerationOptions,
    input: &GeneratorInput<'_>,
    key: Option<&str>,
    qos: QoSClass,
    limiter: &TieredQoSLimiter,
    usage: &UsageReporter,
    cancel: CancellationToken,
) -> Result<SegmentStream, PcsError> {
    let action = format!("{}:streamGenerateContent", model.remote_name);
    let url = build_url(&provider.endpoint, &["models", &action], &[("alt", "sse")])?;
    let body = build_body(options, input);
    let permit = limiter.acquire(qos, &cancel).await?;
    let deadline = Instant::now() + Duration::from_millis(provider.timeout_ms);
    let response = run_request(&permit, &cancel, async {
        usage
            .send(
                post_with_provider(client, url, provider, key)?
                    .header(reqwest::header::ACCEPT, "text/event-stream")
                    .json(&body),
            )
            .await
    })
    .await?;

    Ok(into_segment_stream(
        response,
        GeminiSseDecoder,
        usage.clone(),
        Some(permit),
        cancel,
        Some(deadline),
    ))
}

#[derive(Deserialize)]
struct GeminiEmbedResponse {
    embedding: GeminiValues,
}

#[derive(Deserialize)]
struct GeminiValues {
    values: Vec<f32>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn embed(
    client: &Client,
    provider: &ResolvedProvider,
    remote_model: &str,
    expected_dimension: usize,
    text: &str,
    key: Option<&str>,
    qos: QoSClass,
    limiter: &TieredQoSLimiter,
    usage: &UsageReporter,
    cancel: CancellationToken,
) -> Result<Vec<f32>, PcsError> {
    let action = format!("{remote_model}:embedContent");
    let url = build_url(&provider.endpoint, &["models", &action], &[])?;
    let permit = limiter.acquire(qos, &cancel).await?;
    let response = run_request(&permit, &cancel, async {
        let response = usage
            .send(
                post_with_provider(client, url, provider, key)?.json(&json!({
                    "content": {"parts": [{"text": text}]},
                    "outputDimensionality": expected_dimension
                })),
            )
            .await?;
        usage.decode::<GeminiEmbedResponse>(response).await
    })
    .await?;
    drop(permit);
    validate_vector(response.embedding.values, expected_dimension)
}
