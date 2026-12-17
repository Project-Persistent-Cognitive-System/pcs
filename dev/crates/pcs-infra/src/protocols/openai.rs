//! OpenAI-compatible protocol adapter supporting Chat Completions (multi-dialect),
//! OpenAI Responses API, and Embeddings.

use std::time::Duration;

use eventsource_stream::Event;
use pcs_core::{
    error::PcsError,
    ports::{GenerationOutput, GeneratorInput, PromptSegments, SegmentStream},
    schema::{
        ModelSpec, OpenAiApiMode, OpenAiSystemRole, OpenAiTokenField, QoSClass,
        StructuredOutputMode,
    },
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
        run_request, strip_json_fences, validate_vector, GenerationOptions, ProviderUsage,
        SseDecoder, StreamStep, UsageReporter,
    },
    qos_limiter::TieredQoSLimiter,
};

pub(super) fn query_for_provider(provider: &ResolvedProvider) -> Vec<(&str, &str)> {
    provider
        .api_version
        .as_deref()
        .filter(|v| {
            !v.is_empty() && provider.auth_scheme == pcs_core::schema::AuthScheme::ApiKeyHeader
        })
        .map(|version| vec![("api-version", version)])
        .unwrap_or_default()
}

pub(super) fn chat_token_field(provider: &ResolvedProvider) -> &'static str {
    match provider.dialect.token_field {
        OpenAiTokenField::MaxTokens => "max_tokens",
        OpenAiTokenField::MaxCompletionTokens => "max_completion_tokens",
    }
}

fn user_message(content: &str) -> Value {
    json!({"role": "user", "content": content})
}

fn segmented_messages(seg: PromptSegments<'_>, empty_fallback: &str) -> Vec<Value> {
    if let Some(turns) = parse_wire_turns(seg.frozen_turns) {
        let mut messages = Vec::with_capacity(turns.len() + 1);
        messages.extend(turns.into_iter().map(|turn| {
            let (role, content) = turn.into_message("assistant");
            json!({"role": role, "content": content})
        }));
        messages.push(user_message(seg.ephemeral_tail));
        messages
    } else {
        let combined = format!("{}{}", seg.frozen_turns, seg.ephemeral_tail);
        vec![user_message(if combined.is_empty() {
            empty_fallback
        } else {
            &combined
        })]
    }
}

fn append_prompt_schema(
    messages: &mut [Value],
    provider: &ResolvedProvider,
    input: &GeneratorInput<'_>,
) {
    if let (Some(schema), StructuredOutputMode::PromptOnly | StructuredOutputMode::JsonObject) =
        (input.response_schema, provider.dialect.structured_mode)
    {
        if let Some(last) = messages.last_mut().and_then(Value::as_object_mut) {
            let existing = last.get("content").and_then(Value::as_str).unwrap_or("");
            last.insert("content".into(), json!(format!(
                "{existing}\nReturn strictly valid JSON matching this schema without extra commentary:\n{schema}"
            )));
        }
    }
}

fn chat_messages(provider: &ResolvedProvider, input: &GeneratorInput<'_>) -> Vec<Value> {
    let sys_role = match provider.dialect.system_role {
        OpenAiSystemRole::System => "system",
        OpenAiSystemRole::Developer => "developer",
        OpenAiSystemRole::InlineUser => "user",
    };
    let mut messages = Vec::new();
    match (input.segments, provider.dialect.system_role) {
        (Some(seg), OpenAiSystemRole::InlineUser) => {
            messages.push(user_message(
                &[seg.persona, seg.frozen_turns, seg.ephemeral_tail].concat(),
            ));
        }
        (Some(seg), _) => {
            if !seg.persona.is_empty() {
                messages.push(json!({"role": sys_role, "content": seg.persona}));
            }
            messages.extend(segmented_messages(seg, input.prompt));
        }
        (None, _) => {
            messages.push(user_message(input.prompt));
        }
    }
    append_prompt_schema(&mut messages, provider, input);
    messages
}

pub(super) fn build_chat_body(
    provider: &ResolvedProvider,
    model: &ModelSpec,
    options: GenerationOptions,
    input: &GeneratorInput<'_>,
    stream: bool,
) -> Value {
    let mut map = Map::new();
    map.insert("model".into(), json!(model.remote_name));
    map.insert(
        "messages".into(),
        Value::Array(chat_messages(provider, input)),
    );
    map.insert("stream".into(), json!(stream));
    if stream && provider.dialect.supports_stream_usage {
        map.insert("stream_options".into(), json!({"include_usage": true}));
    }
    if provider.dialect.supports_temperature {
        if let Some(temp) = options.temperature {
            map.insert("temperature".into(), json!(temp));
        }
    }
    if let Some(max_tokens) = options.max_output_tokens {
        map.insert(chat_token_field(provider).into(), json!(max_tokens));
    }
    if let Some(schema) = input.response_schema {
        match provider.dialect.structured_mode {
            StructuredOutputMode::JsonSchema => {
                map.insert(
                    "response_format".into(),
                    json!({
                        "type": "json_schema",
                        "json_schema": {"name": "pcs_action", "schema": schema}
                    }),
                );
            }
            StructuredOutputMode::JsonObject => {
                map.insert("response_format".into(), json!({"type": "json_object"}));
            }
            StructuredOutputMode::PromptOnly => {}
        }
    }
    Value::Object(map)
}

pub(super) fn build_responses_body(
    provider: &ResolvedProvider,
    model: &ModelSpec,
    options: GenerationOptions,
    input: &GeneratorInput<'_>,
    stream: bool,
) -> Value {
    let mut map = Map::new();
    map.insert("model".into(), json!(model.remote_name));
    map.insert("stream".into(), json!(stream));

    let mut messages = match input.segments {
        Some(seg) => {
            if !seg.persona.is_empty() {
                map.insert("instructions".into(), json!(seg.persona));
            }
            if provider.dialect.system_role == OpenAiSystemRole::InlineUser {
                vec![user_message(
                    &[seg.frozen_turns, seg.ephemeral_tail].concat(),
                )]
            } else {
                segmented_messages(seg, "")
            }
        }
        None => vec![user_message(input.prompt)],
    };
    append_prompt_schema(&mut messages, provider, input);
    map.insert("input".into(), Value::Array(messages));
    if provider.dialect.supports_temperature {
        if let Some(temp) = options.temperature {
            map.insert("temperature".into(), json!(temp));
        }
    }
    if let Some(max_tokens) = options.max_output_tokens {
        map.insert("max_output_tokens".into(), json!(max_tokens));
    }
    if let Some(schema) = input.response_schema {
        match provider.dialect.structured_mode {
            StructuredOutputMode::JsonSchema => {
                map.insert(
                    "text".into(),
                    json!({
                        "format": {
                            "type": "json_schema",
                            "name": "pcs_action",
                            "schema": schema
                        }
                    }),
                );
            }
            StructuredOutputMode::JsonObject => {
                map.insert("text".into(), json!({"format": {"type": "json_object"}}));
            }
            StructuredOutputMode::PromptOnly => {}
        }
    }
    Value::Object(map)
}

#[derive(Deserialize)]
struct ChatResponse {
    choices: Vec<CompletionChoice>,
}

#[derive(Deserialize)]
struct CompletionChoice {
    index: u32,
    message: CompletionMessage,
}

#[derive(Deserialize)]
struct CompletionMessage {
    content: Option<String>,
}

#[derive(Deserialize)]
struct ResponsesPayload {
    #[serde(default)]
    output_text: Option<String>,
    #[serde(default)]
    output: Vec<ResponseOutputItem>,
}

#[derive(Deserialize)]
struct ResponseOutputItem {
    #[serde(default)]
    content: Vec<ResponseContentPart>,
}

#[derive(Deserialize)]
struct ResponseContentPart {
    #[serde(rename = "type", default)]
    kind: String,
    #[serde(default)]
    text: Option<String>,
}

#[derive(Deserialize)]
struct WireChatChunk {
    #[serde(default)]
    choices: Vec<WireChatChoice>,
    usage: Option<ProviderUsage>,
    error: Option<Value>,
}

#[derive(Deserialize)]
struct WireChatChoice {
    index: u32,
    delta: Option<WireChatDelta>,
    finish_reason: Option<String>,
}

#[derive(Deserialize)]
struct WireChatDelta {
    content: Option<String>,
}

struct ChatSseDecoder {
    strip_reasoning: bool,
}

impl SseDecoder for ChatSseDecoder {
    fn decode(&mut self, event: Event) -> Result<StreamStep, PcsError> {
        if event.data.trim() == "[DONE]" {
            return Ok(StreamStep {
                done: true,
                ..Default::default()
            });
        }
        if event.event == "error" {
            return Err(inference("provider returned a stream error", false));
        }
        let chunk = serde_json::from_str::<WireChatChunk>(&event.data)
            .map_err(|_| inference("invalid streaming completion payload", false))?;
        if chunk.error.is_some() {
            return Err(inference("provider returned a stream error", false));
        }
        let usage_tokens = chunk.usage.map(|u| u.total_tokens);
        let choice = chunk.choices.into_iter().find(|c| c.index == 0);
        let (text, finished) = choice.map_or((None, false), |choice| {
            let content = choice
                .delta
                .and_then(|d| d.content)
                .filter(|text| !(self.strip_reasoning && text.is_empty()));
            (content, choice.finish_reason.is_some())
        });
        Ok(StreamStep {
            text,
            finished,
            done: false,
            usage_tokens,
        })
    }
}

#[derive(Default)]
struct ResponsesSseDecoder;

impl SseDecoder for ResponsesSseDecoder {
    fn decode(&mut self, event: Event) -> Result<StreamStep, PcsError> {
        if event.data.trim() == "[DONE]" {
            return Ok(StreamStep {
                done: true,
                ..Default::default()
            });
        }
        if event.event == "error" || event.event == "response.failed" {
            return Err(inference("responses stream failed", false));
        }
        let value = serde_json::from_str::<Value>(&event.data)
            .map_err(|_| inference("invalid responses SSE payload", false))?;
        let kind = value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or(event.event.as_str());
        match kind {
            "response.output_text.delta" => Ok(StreamStep {
                text: value
                    .get("delta")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                ..Default::default()
            }),
            "response.completed" => {
                let usage_tokens = value
                    .pointer("/response/usage/total_tokens")
                    .and_then(Value::as_u64);
                Ok(StreamStep {
                    finished: true,
                    done: true,
                    usage_tokens,
                    ..Default::default()
                })
            }
            "response.failed" | "error" => Err(inference("responses stream failed", false)),
            _ => Ok(StreamStep::default()),
        }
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
    let query = query_for_provider(provider);
    let (segments, body) = match provider.dialect.api_mode {
        OpenAiApiMode::ChatCompletions => (
            &["chat", "completions"][..],
            build_chat_body(provider, model, options, input, false),
        ),
        OpenAiApiMode::Responses => (
            &["responses"][..],
            build_responses_body(provider, model, options, input, false),
        ),
    };
    let url = build_url(&provider.endpoint, segments, &query)?;
    let permit = limiter.acquire(qos, &cancel).await?;
    let raw = run_request(&permit, &cancel, async {
        let response = usage
            .send(post_with_provider(client, url, provider, key)?.json(&body))
            .await?;
        usage.decode::<Value>(response).await
    })
    .await?;
    drop(permit);

    // A valid usage receipt survives a missing or malformed text result.
    let total = match &raw["usage"] {
        Value::Null => None,
        receipt => Some(
            receipt["total_tokens"]
                .as_u64()
                .ok_or_else(|| inference("invalid provider usage", false))?,
        ),
    };
    usage.record(total);
    let mut text = match provider.dialect.api_mode {
        OpenAiApiMode::ChatCompletions => {
            let parsed = serde_json::from_value::<ChatResponse>(raw)
                .map_err(|e| inference(format!("invalid chat response: {e}"), false))?;
            parsed
                .choices
                .into_iter()
                .find(|c| c.index == 0)
                .and_then(|c| c.message.content)
                .ok_or_else(|| inference("completion has no text choice", false))?
        }
        OpenAiApiMode::Responses => {
            let parsed = serde_json::from_value::<ResponsesPayload>(raw)
                .map_err(|e| inference(format!("invalid responses payload: {e}"), false))?;
            parsed
                .output_text
                .filter(|t| !t.is_empty())
                .or_else(|| {
                    let parts = parsed
                        .output
                        .into_iter()
                        .flat_map(|item| item.content)
                        .filter(|part| part.kind.is_empty() || part.kind == "output_text")
                        .filter_map(|part| part.text)
                        .collect::<Vec<_>>();
                    (!parts.is_empty()).then(|| parts.concat())
                })
                .ok_or_else(|| inference("responses payload has no output text", false))?
        }
    };
    if input.response_schema.is_some()
        && provider.dialect.structured_mode == StructuredOutputMode::PromptOnly
    {
        text = strip_json_fences(&text).to_owned();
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
    let query = query_for_provider(provider);
    let (segments, body) = match provider.dialect.api_mode {
        OpenAiApiMode::ChatCompletions => (
            &["chat", "completions"][..],
            build_chat_body(provider, model, options, input, true),
        ),
        OpenAiApiMode::Responses => (
            &["responses"][..],
            build_responses_body(provider, model, options, input, true),
        ),
    };
    let url = build_url(&provider.endpoint, segments, &query)?;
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

    let stream = match provider.dialect.api_mode {
        OpenAiApiMode::ChatCompletions => into_segment_stream(
            response,
            ChatSseDecoder {
                strip_reasoning: provider.dialect.strip_reasoning_content,
            },
            usage.clone(),
            Some(permit),
            cancel,
            Some(deadline),
        ),
        OpenAiApiMode::Responses => into_segment_stream(
            response,
            ResponsesSseDecoder,
            usage.clone(),
            Some(permit),
            cancel,
            Some(deadline),
        ),
    };
    Ok(stream)
}

#[derive(Deserialize)]
struct EmbeddingResponse {
    data: Vec<EmbeddingRow>,
    usage: Option<ProviderUsage>,
}

#[derive(Deserialize)]
struct EmbeddingRow {
    index: u32,
    embedding: Vec<f32>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn embed(
    client: &Client,
    provider: &ResolvedProvider,
    remote_model: &str,
    expected_dimension: usize,
    request_dimension: bool,
    text: &str,
    key: Option<&str>,
    qos: QoSClass,
    limiter: &TieredQoSLimiter,
    usage: &UsageReporter,
    cancel: CancellationToken,
) -> Result<Vec<f32>, PcsError> {
    let query = query_for_provider(provider);
    let url = build_url(&provider.endpoint, &["embeddings"], &query)?;
    let mut body = json!({"model": remote_model, "input": text});
    if request_dimension {
        body["dimensions"] = json!(expected_dimension);
    }
    let permit = limiter.acquire(qos, &cancel).await?;
    let response = run_request(&permit, &cancel, async {
        let response = usage
            .send(post_with_provider(client, url, provider, key)?.json(&body))
            .await?;
        usage.decode::<EmbeddingResponse>(response).await
    })
    .await?;
    drop(permit);
    usage.record(response.usage.map(|u| u.total_tokens));
    let mut rows = response.data.into_iter();
    match (rows.next(), rows.next()) {
        (Some(row), None) if row.index == 0 => validate_vector(row.embedding, expected_dimension),
        _ => Err(inference(
            "embedding response must contain one vector at index zero",
            false,
        )),
    }
}
