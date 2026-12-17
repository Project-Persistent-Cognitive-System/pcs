//! Anthropic Messages API adapter with prompt caching breakpoints and forced tool schemas.

use std::time::Duration;

use eventsource_stream::Event;
use pcs_core::{
    error::PcsError,
    ports::{GenerationOutput, GeneratorInput, SegmentStream},
    schema::{ModelCapability, ModelSpec, QoSClass},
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
        push_turn_block, run_request, GenerationOptions, SseDecoder, StreamStep, UsageReporter,
        HISTORY_PREAMBLE,
    },
    qos_limiter::TieredQoSLimiter,
};

const DEFAULT_ANTHROPIC_MAX_TOKENS: u32 = 4096;
const STRUCTURED_TOOL_NAME: &str = "pcs_output";

fn text_block(text: &str, cache: bool) -> Value {
    let mut block = json!({"type": "text", "text": text});
    if cache {
        block["cache_control"] = json!({"type": "ephemeral"});
    }
    block
}

pub(super) fn build_body(
    model: &ModelSpec,
    options: GenerationOptions,
    input: &GeneratorInput<'_>,
    stream: bool,
) -> Value {
    let mut map = Map::new();
    map.insert("model".into(), json!(model.remote_name));
    map.insert(
        "max_tokens".into(),
        json!(options
            .max_output_tokens
            .unwrap_or(DEFAULT_ANTHROPIC_MAX_TOKENS)),
    );
    map.insert("stream".into(), json!(stream));
    if let Some(temp) = options.temperature {
        map.insert("temperature".into(), json!(temp));
    }

    let use_breakpoints = model
        .capabilities
        .contains(&ModelCapability::PromptCacheBreakpoint);

    let mut messages = Vec::new();
    match input.segments {
        Some(seg) => {
            if !seg.persona.is_empty() {
                map.insert(
                    "system".into(),
                    json!([text_block(seg.persona, use_breakpoints)]),
                );
            }
            if let Some(turns) = parse_wire_turns(seg.frozen_turns) {
                let history_len = turns.len();
                for (index, turn) in turns.into_iter().enumerate() {
                    let (role, content) = turn.into_message("assistant");
                    if index == 0 && role == "assistant" {
                        push_turn_block(&mut messages, "user", text_block(HISTORY_PREAMBLE, false));
                    }
                    let cache = use_breakpoints && index + 1 == history_len;
                    push_turn_block(&mut messages, role, text_block(&content, cache));
                }
                push_turn_block(&mut messages, "user", text_block(seg.ephemeral_tail, false));
            } else {
                if !seg.frozen_turns.is_empty() {
                    push_turn_block(
                        &mut messages,
                        "user",
                        text_block(seg.frozen_turns, use_breakpoints),
                    );
                }
                if !seg.ephemeral_tail.is_empty() {
                    push_turn_block(&mut messages, "user", text_block(seg.ephemeral_tail, false));
                }
            }
        }
        None => {
            push_turn_block(&mut messages, "user", text_block(input.prompt, false));
        }
    }
    map.insert(
        "messages".into(),
        Value::Array(
            messages
                .into_iter()
                .map(|(role, content)| json!({"role": role, "content": content}))
                .collect(),
        ),
    );
    if let Some(schema) = input.response_schema {
        map.insert(
            "tools".into(),
            json!([{
                "name": STRUCTURED_TOOL_NAME,
                "description": "Emit the final structured JSON response.",
                "input_schema": schema
            }]),
        );
        map.insert(
            "tool_choice".into(),
            json!({"type": "tool", "name": STRUCTURED_TOOL_NAME}),
        );
    }
    Value::Object(map)
}

#[derive(Deserialize)]
struct AnthropicUsage {
    #[serde(default)]
    input_tokens: u64,
    #[serde(default)]
    output_tokens: u64,
    #[serde(default)]
    cache_creation_input_tokens: u64,
    #[serde(default)]
    cache_read_input_tokens: u64,
}

impl AnthropicUsage {
    fn total(&self) -> u64 {
        self.input_tokens
            .saturating_add(self.output_tokens)
            .saturating_add(self.cache_creation_input_tokens)
            .saturating_add(self.cache_read_input_tokens)
    }
}

#[derive(Deserialize)]
struct AnthropicResponse {
    #[serde(default)]
    content: Vec<AnthropicBlock>,
    usage: Option<AnthropicUsage>,
}

#[derive(Deserialize)]
struct AnthropicBlock {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    input: Option<Value>,
}

#[derive(Default)]
struct AnthropicSseDecoder {
    input_tokens: u64,
    output_tokens: u64,
}

impl SseDecoder for AnthropicSseDecoder {
    fn decode(&mut self, event: Event) -> Result<StreamStep, PcsError> {
        if event.event == "ping"
            || event.event == "content_block_start"
            || event.event == "content_block_stop"
        {
            return Ok(StreamStep::default());
        }
        if event.event == "error" {
            return Err(inference("anthropic returned a stream error", false));
        }
        let value = serde_json::from_str::<Value>(&event.data)
            .map_err(|_| inference("invalid anthropic SSE payload", false))?;
        let kind = value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or(event.event.as_str());
        match kind {
            "message_start" => {
                if let Some(usage) = value.pointer("/message/usage") {
                    if let Ok(parsed) = serde_json::from_value::<AnthropicUsage>(usage.clone()) {
                        self.input_tokens = parsed
                            .input_tokens
                            .saturating_add(parsed.cache_creation_input_tokens)
                            .saturating_add(parsed.cache_read_input_tokens);
                    }
                }
                Ok(StreamStep::default())
            }
            "content_block_delta" => {
                let delta = value.get("delta");
                let text = delta
                    .filter(|d| d.get("type").and_then(Value::as_str) == Some("text_delta"))
                    .and_then(|d| d.get("text"))
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                Ok(StreamStep {
                    text,
                    ..Default::default()
                })
            }
            "message_delta" => {
                if let Some(out) = value
                    .pointer("/usage/output_tokens")
                    .and_then(Value::as_u64)
                {
                    self.output_tokens = out;
                }
                let finished = value
                    .pointer("/delta/stop_reason")
                    .and_then(Value::as_str)
                    .is_some();
                let total = self.input_tokens.saturating_add(self.output_tokens);
                Ok(StreamStep {
                    finished,
                    usage_tokens: (total > 0).then_some(total),
                    ..Default::default()
                })
            }
            "message_stop" => {
                let total = self.input_tokens.saturating_add(self.output_tokens);
                Ok(StreamStep {
                    finished: true,
                    done: true,
                    usage_tokens: (total > 0).then_some(total),
                    ..Default::default()
                })
            }
            "error" => Err(inference("anthropic stream error event", false)),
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
    let url = build_url(&provider.endpoint, &["messages"], &[])?;
    let body = build_body(model, options, input, false);
    let permit = limiter.acquire(qos, &cancel).await?;
    let response = run_request(&permit, &cancel, async {
        let response = usage
            .send(post_with_provider(client, url, provider, key)?.json(&body))
            .await?;
        usage.decode::<AnthropicResponse>(response).await
    })
    .await?;
    drop(permit);
    let total = response.usage.map(|u| u.total());
    usage.record(total);

    let text = if input.response_schema.is_some() {
        response
            .content
            .into_iter()
            .find(|block| {
                block.kind == "tool_use" && block.name.as_deref() == Some(STRUCTURED_TOOL_NAME)
            })
            .and_then(|block| block.input)
            .map(|value| value.to_string())
            .ok_or_else(|| {
                inference(
                    "anthropic response missing structured tool_use output",
                    false,
                )
            })?
    } else {
        let text = response
            .content
            .into_iter()
            .filter(|block| block.kind == "text")
            .filter_map(|block| block.text)
            .collect::<String>();
        if text.is_empty() {
            return Err(inference("anthropic response has no text content", false));
        }
        text
    };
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
    let url = build_url(&provider.endpoint, &["messages"], &[])?;
    let body = build_body(model, options, input, true);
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
        AnthropicSseDecoder::default(),
        usage.clone(),
        Some(permit),
        cancel,
        Some(deadline),
    ))
}
