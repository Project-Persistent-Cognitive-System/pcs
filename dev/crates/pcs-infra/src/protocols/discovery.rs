//! Provider model listing: per-vendor list endpoints parsed leniently into `DiscoveredModel`.
//!
//! The listing never persists anything and never echoes upstream text or credentials: every
//! message is a fixed sentence plus a status code or a count.

use std::time::Duration;

use pcs_core::schema::{ModelKind, ProviderProtocol};
use reqwest::{Client, Method, Url};
use serde::Serialize;
use serde_json::Value;
use tokio::time::Instant;

use super::{build_url, openai, request_with_provider};
use crate::{
    model_catalog::{
        catalog_models, default_catalog_preset, finalize, merge, mock_models, sanitize_raw,
        unsupported_reason_for, DiscoveredModel, RawModel,
    },
    presets::{preset_model_listing, ModelListing, ResolvedProvider},
};

/// Whole-operation deadline, covering every page and sub-request.
pub const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(10);
/// Maximum bytes read from one response body.
pub const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;
/// Maximum number of models returned.
pub const MAX_MODELS: usize = 2000;
const MAX_PAGES: usize = 5;

#[derive(Debug, Clone, Serialize)]
pub struct ModelDiscoveryOutcome {
    pub ok: bool,
    pub mode: &'static str,
    pub source: &'static str,
    pub latency_ms: u64,
    pub message: String,
    pub truncated: bool,
    pub models: Vec<DiscoveredModel>,
}

enum Failure {
    Status(u16),
    Timeout,
    Connect,
    TooLarge,
    Parse,
    Other,
}

impl Failure {
    fn message(&self) -> String {
        let reason = match self {
            Self::Status(code @ (401 | 403)) => format!("供应商拒绝鉴权（HTTP {code}）"),
            Self::Status(code @ (404 | 405)) => format!("模型列表端点不可用（HTTP {code}）"),
            Self::Status(code) => format!("供应商返回 HTTP {code}"),
            Self::Timeout => "获取模型列表超时（10 秒）".to_owned(),
            Self::Connect => "供应商网络不可达或连接失败".to_owned(),
            Self::TooLarge => "模型列表响应超过 8 MiB 上限".to_owned(),
            Self::Parse => "模型列表响应无法解析".to_owned(),
            Self::Other => "供应商未返回有效 HTTP 响应".to_owned(),
        };
        format!("{reason}，已列出内置目录")
    }
}

fn map_request_error(error: &reqwest::Error) -> Failure {
    if error.is_timeout() {
        Failure::Timeout
    } else if error.is_connect() {
        Failure::Connect
    } else {
        Failure::Other
    }
}

fn style_for_protocol(protocol: ProviderProtocol) -> ModelListing {
    match protocol {
        ProviderProtocol::OpenAiCompat => ModelListing::Openai,
        ProviderProtocol::Anthropic => ModelListing::Anthropic,
        ProviderProtocol::Gemini => ModelListing::Gemini,
        ProviderProtocol::TypesafeJev => ModelListing::Typesafe,
        ProviderProtocol::Mock => ModelListing::Mock,
    }
}

fn elapsed_ms(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// List models for a resolved provider. Forced offline, mock and `none` never touch the network.
pub async fn discover_provider_models(
    client: &Client,
    provider: &ResolvedProvider,
    preset_id: Option<&str>,
    offline: bool,
) -> ModelDiscoveryOutcome {
    discover_with_deadline(client, provider, preset_id, offline, DISCOVERY_TIMEOUT).await
}

async fn discover_with_deadline(
    client: &Client,
    provider: &ResolvedProvider,
    preset_id: Option<&str>,
    offline: bool,
    deadline: Duration,
) -> ModelDiscoveryOutcome {
    let style = preset_id
        .and_then(preset_model_listing)
        .unwrap_or_else(|| style_for_protocol(provider.protocol));
    let catalog_preset = preset_id.or_else(|| default_catalog_preset(provider.protocol));
    let local =
        |mode: &'static str, message: &str, models: Vec<DiscoveredModel>| ModelDiscoveryOutcome {
            ok: true,
            mode,
            source: "registry",
            latency_ms: 0,
            message: message.to_owned(),
            truncated: false,
            models,
        };
    let builtin = || {
        if style == ModelListing::Mock {
            mock_models()
        } else {
            catalog_models(catalog_preset)
        }
    };
    if offline {
        return local(
            "offline",
            "实例运行在强制离线模式，仅列出内置目录",
            builtin(),
        );
    }
    match style {
        ModelListing::Mock => {
            return local("mock", "本地 Mock 驱动，固定模型列表", mock_models());
        }
        ModelListing::None => {
            return local(
                "catalog",
                "该供应商没有模型列表接口，已列出内置目录；请手动填写模型名（Azure 使用部署名）",
                catalog_models(catalog_preset),
            );
        }
        ModelListing::Openai
        | ModelListing::Typesafe
        | ModelListing::OpenRouter
        | ModelListing::Anthropic
        | ModelListing::Gemini
        | ModelListing::Siliconflow => {}
    }

    let fallback = |latency_ms: u64, message: String| ModelDiscoveryOutcome {
        ok: false,
        mode: "live",
        source: "registry",
        latency_ms,
        message,
        truncated: false,
        models: catalog_models(catalog_preset),
    };
    let key = provider.resolve_api_key();
    if provider.auth_required && key.is_none() {
        return fallback(
            0,
            "缺少有效凭证（环境变量未设置且无本地 API Key），已列出内置目录".into(),
        );
    }
    let start = Instant::now();
    let fetcher = Fetcher {
        client,
        provider,
        key: key.as_deref(),
    };
    let result = tokio::time::timeout(deadline, fetcher.collect(style))
        .await
        .unwrap_or(Err(Failure::Timeout));
    match result {
        Ok(raws) => {
            let merged = raws
                .into_iter()
                .filter_map(sanitize_raw)
                .map(merge)
                .collect();
            let (models, truncated) = finalize(merged);
            let message = if truncated {
                format!("已获取 {} 个模型（列表过长，已截断）", models.len())
            } else {
                format!("已获取 {} 个模型", models.len())
            };
            ModelDiscoveryOutcome {
                ok: true,
                mode: "live",
                source: "provider",
                latency_ms: elapsed_ms(start),
                message,
                truncated,
                models,
            }
        }
        Err(failure) => fallback(elapsed_ms(start), failure.message()),
    }
}

struct Fetcher<'a> {
    client: &'a Client,
    provider: &'a ResolvedProvider,
    key: Option<&'a str>,
}

impl Fetcher<'_> {
    async fn collect(&self, style: ModelListing) -> Result<Vec<RawModel>, Failure> {
        match style {
            ModelListing::Typesafe => {
                let url =
                    super::jev::models_url(&self.provider.endpoint).map_err(|_| Failure::Other)?;
                let body = self.get_json(url).await?;
                let rows = body
                    .get("models")
                    .and_then(Value::as_array)
                    .ok_or(Failure::Parse)?;
                Ok(rows
                    .iter()
                    .filter_map(|entry| {
                        Some(RawModel {
                            remote_name: entry.get("name")?.as_str()?.to_owned(),
                            kind: Some(ModelKind::Judge),
                            ..Default::default()
                        })
                    })
                    .collect())
            }
            ModelListing::OpenRouter => {
                let mut rows = self.openai_list(None).await?;
                let url = build_url(&self.provider.endpoint, &["embeddings", "models"], &[])
                    .map_err(|_| Failure::Other)?;
                let body = self.get_json(url).await?;
                rows.extend(
                    body.get("data")
                        .and_then(Value::as_array)
                        .ok_or(Failure::Parse)?
                        .iter()
                        .filter_map(parse_openai_entry)
                        .map(|mut entry| {
                            entry.kind = Some(ModelKind::Embedding);
                            entry
                        }),
                );
                Ok(rows)
            }
            ModelListing::Openai => self.openai_list(None).await,
            ModelListing::Siliconflow => {
                let mut all = self.openai_list(Some(("chat", ModelKind::Chat))).await?;
                all.extend(
                    self.openai_list(Some(("embedding", ModelKind::Embedding)))
                        .await?,
                );
                Ok(all)
            }
            ModelListing::Anthropic => self.anthropic_list().await,
            ModelListing::Gemini => self.gemini_list().await,
            ModelListing::Mock | ModelListing::None => Ok(Vec::new()),
        }
    }

    async fn get_json(&self, url: Url) -> Result<Value, Failure> {
        let request = request_with_provider(self.client, Method::GET, url, self.provider, self.key)
            .map_err(|_| Failure::Other)?;
        let mut response = request.send().await.map_err(|e| map_request_error(&e))?;
        let status = response.status();
        if !status.is_success() {
            return Err(Failure::Status(status.as_u16()));
        }
        if response
            .content_length()
            .is_some_and(|len| len > MAX_BODY_BYTES as u64)
        {
            return Err(Failure::TooLarge);
        }
        let mut body: Vec<u8> = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|e| map_request_error(&e))? {
            if body.len().saturating_add(chunk.len()) > MAX_BODY_BYTES {
                return Err(Failure::TooLarge);
            }
            body.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&body).map_err(|_| Failure::Parse)
    }

    async fn openai_list(
        &self,
        sub_type: Option<(&str, ModelKind)>,
    ) -> Result<Vec<RawModel>, Failure> {
        let mut pairs = openai::query_for_provider(self.provider);
        if let Some((name, _)) = sub_type {
            pairs.push(("sub_type", name));
        }
        let url =
            build_url(&self.provider.endpoint, &["models"], &pairs).map_err(|_| Failure::Other)?;
        let body = self.get_json(url).await?;
        let entries = body
            .get("data")
            .and_then(Value::as_array)
            .ok_or(Failure::Parse)?;
        Ok(entries
            .iter()
            .filter_map(parse_openai_entry)
            .map(|mut raw| {
                if let Some((_, kind)) = sub_type {
                    raw.kind = Some(kind);
                }
                raw
            })
            .collect())
    }

    async fn anthropic_list(&self) -> Result<Vec<RawModel>, Failure> {
        let mut all = Vec::new();
        let mut after: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let mut pairs = vec![("limit", "1000")];
            if let Some(cursor) = &after {
                pairs.push(("after_id", cursor.as_str()));
            }
            let url = build_url(&self.provider.endpoint, &["models"], &pairs)
                .map_err(|_| Failure::Other)?;
            let body = self.get_json(url).await?;
            let entries = body
                .get("data")
                .and_then(Value::as_array)
                .ok_or(Failure::Parse)?;
            all.extend(entries.iter().filter_map(parse_anthropic_entry));
            let more = body.get("has_more").and_then(Value::as_bool) == Some(true);
            let last = body
                .get("last_id")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or_else(|| {
                    entries
                        .last()
                        .and_then(|entry| entry.get("id"))
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                });
            match (more, last) {
                (true, Some(cursor)) => after = Some(cursor),
                _ => break,
            }
        }
        Ok(all)
    }

    async fn gemini_list(&self) -> Result<Vec<RawModel>, Failure> {
        let mut all = Vec::new();
        let mut token: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let mut pairs = vec![("pageSize", "1000")];
            if let Some(next) = &token {
                pairs.push(("pageToken", next.as_str()));
            }
            let url = build_url(&self.provider.endpoint, &["models"], &pairs)
                .map_err(|_| Failure::Other)?;
            let body = self.get_json(url).await?;
            let entries = body
                .get("models")
                .and_then(Value::as_array)
                .ok_or(Failure::Parse)?;
            all.extend(entries.iter().filter_map(parse_gemini_entry));
            token = body
                .get("nextPageToken")
                .and_then(Value::as_str)
                .filter(|next| !next.is_empty())
                .map(str::to_owned);
            if token.is_none() {
                break;
            }
        }
        Ok(all)
    }
}

fn string_at(value: &Value, pointer: &str) -> Option<String> {
    value
        .pointer(pointer)
        .and_then(Value::as_str)
        .map(str::to_owned)
}

fn bool_at(value: &Value, pointer: &str) -> Option<bool> {
    value.pointer(pointer).and_then(Value::as_bool)
}

fn positive_u32(value: &Value) -> Option<u32> {
    let number = value.as_u64().or_else(|| {
        value
            .as_f64()
            .filter(|n| n.is_finite() && *n >= 1.0 && *n <= f64::from(u32::MAX))
            .map(|n| n as u64)
    })?;
    u32::try_from(number).ok().filter(|n| *n > 0)
}

fn first_u32(value: &Value, pointers: &[&str]) -> Option<u32> {
    pointers
        .iter()
        .find_map(|pointer| value.pointer(pointer).and_then(positive_u32))
}

fn string_list(value: &Value, pointer: &str) -> Vec<String> {
    value
        .pointer(pointer)
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn first_list(value: &Value, pointers: &[&str]) -> Vec<String> {
    pointers
        .iter()
        .map(|pointer| string_list(value, pointer))
        .find(|list| !list.is_empty())
        .unwrap_or_default()
}

fn push_unique(list: &mut Vec<String>, item: &str) {
    if !list.iter().any(|existing| existing == item) {
        list.push(item.to_owned());
    }
}

fn parse_openai_entry(entry: &Value) -> Option<RawModel> {
    let mut raw = RawModel {
        remote_name: string_at(entry, "/id")?,
        owned_by: string_at(entry, "/owned_by"),
        display_name: string_at(entry, "/name").or_else(|| string_at(entry, "/display_name")),
        created_unix_ms: entry
            .get("created")
            .and_then(Value::as_u64)
            .and_then(|seconds| seconds.checked_mul(1000)),
        context_window: first_u32(
            entry,
            &[
                "/context_length",
                "/context_window",
                "/max_context_length",
                "/max_model_len",
                "/top_provider/context_length",
            ],
        ),
        max_output: first_u32(
            entry,
            &[
                "/max_output_tokens",
                "/max_completion_tokens",
                "/top_provider/max_completion_tokens",
            ],
        ),
        input_modalities: first_list(
            entry,
            &["/input_modalities", "/architecture/input_modalities"],
        ),
        output_modalities: first_list(
            entry,
            &["/output_modalities", "/architecture/output_modalities"],
        ),
        supports_reasoning: bool_at(entry, "/supports_reasoning"),
        ..RawModel::default()
    };
    if entry.get("capabilities").is_some_and(Value::is_object) {
        let flag = |name: &str| bool_at(entry, &format!("/capabilities/{name}"));
        if flag("embedding") == Some(true) {
            raw.kind = Some(ModelKind::Embedding);
        } else if flag("completion_chat") == Some(true) {
            raw.kind = Some(ModelKind::Chat);
        }
        raw.supports_tools = flag("function_calling");
        if flag("vision") == Some(true) {
            push_unique(&mut raw.input_modalities, "image");
        }
    }
    if bool_at(entry, "/supports_image_in") == Some(true) {
        push_unique(&mut raw.input_modalities, "image");
    }
    if let Some(params) = entry.get("supported_parameters").and_then(Value::as_array) {
        let has = |name: &str| params.iter().any(|item| item.as_str() == Some(name));
        if has("tools") {
            raw.supports_tools = Some(true);
        }
        if has("structured_outputs") || has("response_format") {
            raw.supports_structured_output = Some(true);
        }
        if has("reasoning") {
            raw.supports_reasoning = Some(true);
        }
    }
    if entry.get("effort").is_some_and(Value::is_object) {
        raw.supports_reasoning = Some(true);
    }
    if entry
        .get("deprecation")
        .is_some_and(|value| !value.is_null())
    {
        raw.deprecated = Some(true);
    }
    if raw.kind.is_none()
        && raw.output_modalities.iter().any(|item| {
            matches!(
                item.to_ascii_lowercase().as_str(),
                "embeddings" | "embedding"
            )
        })
    {
        raw.kind = Some(ModelKind::Embedding);
    }
    Some(raw)
}

fn parse_anthropic_entry(entry: &Value) -> Option<RawModel> {
    let capability = |name: &str| {
        let value = entry.get("capabilities")?.get(name)?;
        value
            .as_bool()
            .or_else(|| value.get("supported").and_then(Value::as_bool))
    };
    let mut raw = RawModel {
        remote_name: string_at(entry, "/id")?,
        display_name: string_at(entry, "/display_name"),
        kind: Some(ModelKind::Chat),
        context_window: first_u32(entry, &["/max_input_tokens"]),
        max_output: first_u32(entry, &["/max_tokens"]),
        supports_structured_output: capability("structured_outputs"),
        supports_reasoning: capability("thinking"),
        ..RawModel::default()
    };
    if capability("image_input") == Some(true) {
        push_unique(&mut raw.input_modalities, "image");
    }
    if matches!(
        string_at(entry, "/lifecycle").as_deref(),
        Some("deprecated" | "retired")
    ) {
        raw.deprecated = Some(true);
    }
    Some(raw)
}

fn parse_gemini_entry(entry: &Value) -> Option<RawModel> {
    let full = string_at(entry, "/name")?;
    let name = full.strip_prefix("models/").unwrap_or(&full).to_owned();
    let mut raw = RawModel {
        display_name: string_at(entry, "/displayName"),
        context_window: first_u32(entry, &["/inputTokenLimit"]),
        max_output: first_u32(entry, &["/outputTokenLimit"]),
        supports_reasoning: bool_at(entry, "/thinking"),
        ..RawModel::default()
    };
    if entry
        .get("supportedGenerationMethods")
        .is_some_and(Value::is_array)
    {
        let methods = string_list(entry, "/supportedGenerationMethods");
        let has = |name: &str| methods.iter().any(|method| method == name);
        if has("generateContent") {
            raw.kind = Some(ModelKind::Chat);
        } else if has("embedContent") {
            raw.kind = Some(ModelKind::Embedding);
        } else {
            raw.unsupported_reason = Some(unsupported_reason_for(&name));
        }
    }
    if raw.kind == Some(ModelKind::Embedding) {
        raw.dimension_param = Some(true);
    }
    raw.remote_name = name;
    Some(raw)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::{presets::resolve_provider, protocols::test_http};
    use pcs_core::schema::ProviderSpec;

    const KEY: &str = "fixture-only-discovery-secret";
    const UPSTREAM_TEXT: &str = "upstream-body-marker";

    fn provider(
        preset: &str,
        endpoint: &str,
    ) -> Result<ResolvedProvider, Box<dyn std::error::Error>> {
        Ok(resolve_provider(&ProviderSpec {
            id: "discover".into(),
            preset: Some(preset.into()),
            endpoint: Some(endpoint.into()),
            api_key: Some(KEY.into()),
            api_key_env: Some(String::new()),
            ..ProviderSpec::default()
        })?)
    }

    fn client() -> Result<Client, reqwest::Error> {
        Client::builder().no_proxy().build()
    }

    fn by_name<'a>(outcome: &'a ModelDiscoveryOutcome, name: &str) -> Option<&'a DiscoveredModel> {
        outcome
            .models
            .iter()
            .find(|model| model.remote_name == name)
    }

    fn assert_clean(outcome: &ModelDiscoveryOutcome) -> Result<(), serde_json::Error> {
        let text = serde_json::to_string(outcome)?;
        assert!(
            !text.contains(KEY) && !text.contains(UPSTREAM_TEXT) && !text.contains("127.0.0.1")
        );
        Ok(())
    }

    #[tokio::test]
    async fn openai_style_parses_vendor_specific_shapes() -> Result<(), Box<dyn std::error::Error>>
    {
        let body = json!({"object":"list","data":[
            {"id":"text-embedding-3-small","object":"model","owned_by":"system","created":1705948997},
            {"id":"vllm-model","max_model_len":32768},
            {"id":"mistral-embed","capabilities":{"completion_chat":false,"embedding":true,"function_calling":false,"vision":false}},
            {"id":"mistral-large","capabilities":{"completion_chat":true,"embedding":false,"function_calling":true,"vision":true}},
            {"id":"kimi-k2","context_length":262144,"supports_image_in":true,"supports_reasoning":true},
            {"id":"vendor/router-model","name":"Router Model","architecture":{"input_modalities":["text","image"],"output_modalities":["text"]},
             "top_provider":{"context_length":128000,"max_completion_tokens":16384},
             "supported_parameters":["tools","structured_outputs","reasoning"]},
            {"id":"deepseek-reasoner","effort":{"levels":["high"]}},
            {"id":"old-model","deprecation":{"date":"2025-01-01"}},
            {"id":"embed-by-modality","output_modalities":["embeddings"]},
            {"id":"whisper-1"}
        ]})
        .to_string();
        let (endpoint, request) = test_http::script(vec![(200, body)])?;
        let outcome = discover_provider_models(
            &client()?,
            &provider("openai", &format!("{endpoint}/v1"))?,
            Some("openai"),
            false,
        )
        .await;
        assert!(outcome.ok, "{}", outcome.message);
        assert_eq!((outcome.mode, outcome.source), ("live", "provider"));
        assert_eq!(outcome.message, "已获取 10 个模型");
        let requests = request.await??;
        assert!(requests[0].request_line.starts_with("GET /v1/models HTTP/"));
        assert!(requests[0]
            .headers
            .contains(&format!("authorization: Bearer {KEY}")));

        let small = by_name(&outcome, "text-embedding-3-small").ok_or("missing small")?;
        assert_eq!(small.kind, Some(ModelKind::Embedding));
        assert_eq!(small.owned_by.as_deref(), Some("system"));
        assert_eq!(small.created_unix_ms, Some(1_705_948_997_000));
        assert_eq!(small.default_dimension, Some(1536));
        assert_eq!(small.dimension_param, Some(true));

        let vllm = by_name(&outcome, "vllm-model").ok_or("missing vllm")?;
        assert_eq!(
            (vllm.context_window, vllm.kind),
            (Some(32768), Some(ModelKind::Chat))
        );

        let mistral = by_name(&outcome, "mistral-embed").ok_or("missing mistral")?;
        assert_eq!(
            mistral.kind_source,
            Some(crate::model_catalog::DataSource::Provider)
        );
        assert_eq!(mistral.supports_tools, Some(false));
        let large = by_name(&outcome, "mistral-large").ok_or("missing large")?;
        assert_eq!(large.supports_tools, Some(true));
        assert_eq!(large.input_modalities, vec!["image".to_owned()]);

        let kimi = by_name(&outcome, "kimi-k2").ok_or("missing kimi")?;
        assert_eq!(kimi.context_window, Some(262_144));
        assert_eq!(kimi.supports_reasoning, Some(true));
        assert_eq!(kimi.input_modalities, vec!["image".to_owned()]);

        let router = by_name(&outcome, "vendor/router-model").ok_or("missing router")?;
        assert_eq!(router.display_name.as_deref(), Some("Router Model"));
        assert_eq!(
            (router.context_window, router.max_output),
            (Some(128_000), Some(16_384))
        );
        assert_eq!(
            router.input_modalities,
            vec!["text".to_owned(), "image".to_owned()]
        );
        assert_eq!(
            (
                router.supports_tools,
                router.supports_structured_output,
                router.supports_reasoning
            ),
            (Some(true), Some(true), Some(true))
        );

        let reasoner = by_name(&outcome, "deepseek-reasoner").ok_or("missing reasoner")?;
        assert_eq!(reasoner.supports_reasoning, Some(true));
        assert_eq!(
            by_name(&outcome, "old-model")
                .ok_or("missing old")?
                .deprecated,
            Some(true)
        );
        assert_eq!(
            outcome.models.last().map(|m| m.remote_name.as_str()),
            Some("old-model")
        );
        let modal = by_name(&outcome, "embed-by-modality").ok_or("missing modal")?;
        assert_eq!(modal.kind, Some(ModelKind::Embedding));
        let whisper = by_name(&outcome, "whisper-1").ok_or("missing whisper")?;
        assert_eq!(
            (whisper.kind, whisper.unsupported_reason),
            (None, Some("audio"))
        );
        assert_clean(&outcome)?;
        Ok(())
    }

    #[tokio::test]
    async fn anthropic_style_follows_pagination_and_capabilities(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let page1 = json!({"data":[{
            "id":"claude-a","display_name":"Claude A","max_input_tokens":200000,"max_tokens":64000,
            "capabilities":{"image_input":{"supported":true},"structured_outputs":{"supported":false},"thinking":true}
        }],"has_more":true,"last_id":"claude-a"})
        .to_string();
        let page2 =
            json!({"data":[{"id":"claude-b","lifecycle":"retired"}],"has_more":false}).to_string();
        let (endpoint, requests) = test_http::script(vec![(200, page1), (200, page2)])?;
        let outcome = discover_provider_models(
            &client()?,
            &provider("anthropic", &format!("{endpoint}/v1"))?,
            Some("anthropic"),
            false,
        )
        .await;
        assert!(outcome.ok, "{}", outcome.message);
        let requests = requests.await??;
        assert!(requests[0]
            .request_line
            .starts_with("GET /v1/models?limit=1000 HTTP/"));
        assert!(requests[1]
            .request_line
            .starts_with("GET /v1/models?limit=1000&after_id=claude-a HTTP/"));
        assert!(requests[0].headers.contains(&format!("x-api-key: {KEY}")));
        assert!(requests[0]
            .headers
            .contains("anthropic-version: 2023-06-01"));
        let a = by_name(&outcome, "claude-a").ok_or("missing a")?;
        assert_eq!(a.display_name.as_deref(), Some("Claude A"));
        assert_eq!(
            (a.context_window, a.max_output),
            (Some(200_000), Some(64_000))
        );
        assert_eq!(a.input_modalities, vec!["image".to_owned()]);
        assert_eq!(
            (a.supports_structured_output, a.supports_reasoning, a.kind),
            (Some(false), Some(true), Some(ModelKind::Chat))
        );
        assert_eq!(
            by_name(&outcome, "claude-b").ok_or("missing b")?.deprecated,
            Some(true)
        );
        Ok(())
    }

    #[tokio::test]
    async fn gemini_style_follows_page_tokens_and_generation_methods(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let page1 = json!({"models":[
            {"name":"models/gemini-2.5-flash","displayName":"Gemini Flash","inputTokenLimit":1048576,
             "outputTokenLimit":65536,"supportedGenerationMethods":["generateContent","countTokens"],"thinking":true}
        ],"nextPageToken":"tok2"})
        .to_string();
        let page2 = json!({"models":[
            {"name":"models/gemini-embedding-001","supportedGenerationMethods":["embedContent"]},
            {"name":"models/imagen-4.0","supportedGenerationMethods":["predict"]},
            {"name":"models/mystery","supportedGenerationMethods":[]}
        ]})
        .to_string();
        let (endpoint, requests) = test_http::script(vec![(200, page1), (200, page2)])?;
        let outcome = discover_provider_models(
            &client()?,
            &provider("gemini", &format!("{endpoint}/v1beta"))?,
            Some("gemini"),
            false,
        )
        .await;
        assert!(outcome.ok, "{}", outcome.message);
        let requests = requests.await??;
        assert!(requests[0]
            .request_line
            .starts_with("GET /v1beta/models?pageSize=1000 HTTP/"));
        assert!(requests[1]
            .request_line
            .starts_with("GET /v1beta/models?pageSize=1000&pageToken=tok2 HTTP/"));
        assert!(requests[0]
            .headers
            .contains(&format!("x-goog-api-key: {KEY}")));
        let flash = by_name(&outcome, "gemini-2.5-flash").ok_or("missing flash")?;
        assert_eq!(flash.kind, Some(ModelKind::Chat));
        assert_eq!(
            (flash.context_window, flash.max_output),
            (Some(1_048_576), Some(65_536))
        );
        assert_eq!(flash.supports_reasoning, Some(true));
        let embed = by_name(&outcome, "gemini-embedding-001").ok_or("missing embed")?;
        assert_eq!(embed.kind, Some(ModelKind::Embedding));
        assert_eq!(embed.supported_dimensions, vec![3072, 1536, 768]);
        assert_eq!(embed.dimension_param, Some(true));
        let imagen = by_name(&outcome, "imagen-4.0").ok_or("missing imagen")?;
        assert_eq!(
            (imagen.kind, imagen.unsupported_reason),
            (None, Some("image"))
        );
        let mystery = by_name(&outcome, "mystery").ok_or("missing mystery")?;
        assert_eq!(mystery.unsupported_reason, Some("image"));
        Ok(())
    }

    #[tokio::test]
    async fn siliconflow_issues_chat_then_embedding_requests(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let chat = json!({"data":[{"id":"Qwen/Qwen3-8B"}]}).to_string();
        let embedding =
            json!({"data":[{"id":"BAAI/bge-m3"},{"id":"Qwen/Qwen3-Embedding-8B"}]}).to_string();
        let (endpoint, requests) = test_http::script(vec![(200, chat), (200, embedding)])?;
        let outcome = discover_provider_models(
            &client()?,
            &provider("siliconflow", &format!("{endpoint}/v1"))?,
            Some("siliconflow"),
            false,
        )
        .await;
        assert!(outcome.ok, "{}", outcome.message);
        let requests = requests.await??;
        assert!(requests[0]
            .request_line
            .starts_with("GET /v1/models?sub_type=chat HTTP/"));
        assert!(requests[1]
            .request_line
            .starts_with("GET /v1/models?sub_type=embedding HTTP/"));
        let qwen = by_name(&outcome, "Qwen/Qwen3-8B").ok_or("missing chat")?;
        assert_eq!(qwen.kind, Some(ModelKind::Chat));
        let bge = by_name(&outcome, "BAAI/bge-m3").ok_or("missing bge")?;
        assert_eq!(
            (bge.kind, bge.default_dimension),
            (Some(ModelKind::Embedding), Some(1024))
        );
        let other = by_name(&outcome, "Qwen/Qwen3-Embedding-8B").ok_or("missing embedding")?;
        assert_eq!(
            other.kind_source,
            Some(crate::model_catalog::DataSource::Provider)
        );
        Ok(())
    }

    #[tokio::test]
    async fn offline_mock_and_unlisted_providers_make_no_requests(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
        listener.set_nonblocking(true)?;
        let endpoint = format!("http://{}/v1", listener.local_addr()?);
        let client = client()?;

        let live = provider("openai", &endpoint)?;
        let offline = discover_provider_models(&client, &live, Some("openai"), true).await;
        assert_eq!(
            (offline.ok, offline.mode, offline.source),
            (true, "offline", "registry")
        );
        assert_eq!(offline.models.len(), 3);

        let mock = provider("mock", &endpoint)?;
        let mocked = discover_provider_models(&client, &mock, Some("mock"), false).await;
        assert_eq!((mocked.ok, mocked.mode), (true, "mock"));
        let kinds: Vec<_> = mocked.models.iter().map(|m| m.kind).collect();
        assert_eq!(kinds.len(), 3);
        let embed = by_name(&mocked, "mock-embed").ok_or("missing mock-embed")?;
        assert_eq!(
            (embed.default_dimension, embed.dimension_param),
            (Some(1536), Some(true))
        );

        let azure = provider("azure_openai", &endpoint)?;
        let catalog = discover_provider_models(&client, &azure, Some("azure_openai"), false).await;
        assert_eq!(
            (catalog.ok, catalog.mode, catalog.source),
            (true, "catalog", "registry")
        );
        assert!(catalog.message.contains("手动填写"));

        let jev = provider("typesafe_jev", &endpoint)?;
        let jev_out = discover_provider_models(&client, &jev, Some("typesafe_jev"), true).await;
        assert_eq!(jev_out.mode, "offline");
        assert_eq!(
            jev_out.models.first().map(|m| m.kind),
            Some(Some(ModelKind::Judge))
        );
        assert!(
            matches!(listener.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock)
        );
        Ok(())
    }

    #[tokio::test]
    async fn auth_failure_falls_back_to_the_catalog_without_echoing_the_response(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (endpoint, request) = test_http::script(vec![(401, format!("{KEY} {UPSTREAM_TEXT}"))])?;
        let outcome = discover_provider_models(
            &client()?,
            &provider("openai", &format!("{endpoint}/v1?key={KEY}"))?,
            Some("openai"),
            false,
        )
        .await;
        request.await??;
        assert!(!outcome.ok);
        assert_eq!((outcome.mode, outcome.source), ("live", "registry"));
        assert_eq!(
            outcome.message,
            "供应商拒绝鉴权（HTTP 401），已列出内置目录"
        );
        assert_eq!(outcome.models.len(), 3);
        assert_clean(&outcome)?;

        let (endpoint, request) = test_http::script(vec![(200, UPSTREAM_TEXT.to_owned())])?;
        let parse = discover_provider_models(
            &client()?,
            &provider("openai", &format!("{endpoint}/v1"))?,
            Some("openai"),
            false,
        )
        .await;
        request.await??;
        assert!(!parse.ok);
        assert_eq!(parse.message, "模型列表响应无法解析，已列出内置目录");
        assert_clean(&parse)?;
        Ok(())
    }

    #[tokio::test]
    async fn missing_credentials_never_reach_the_network() -> Result<(), Box<dyn std::error::Error>>
    {
        let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
        listener.set_nonblocking(true)?;
        let mut live = provider("openai", &format!("http://{}/v1", listener.local_addr()?))?;
        live.api_key = None;
        let outcome = discover_provider_models(&client()?, &live, Some("openai"), false).await;
        assert!(!outcome.ok);
        assert_eq!((outcome.mode, outcome.latency_ms), ("live", 0));
        assert!(outcome.message.contains("缺少有效凭证"));
        assert!(
            matches!(listener.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock)
        );
        Ok(())
    }

    #[tokio::test]
    async fn oversized_bodies_abort_and_slow_servers_time_out(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let padding = "x".repeat(MAX_BODY_BYTES + 1024);
        let (endpoint, request) = test_http::script(vec![(200, padding)])?;
        let outcome = discover_provider_models(
            &client()?,
            &provider("openai", &format!("{endpoint}/v1"))?,
            Some("openai"),
            false,
        )
        .await;
        let _ = request.await?;
        assert!(!outcome.ok);
        assert_eq!(
            outcome.message,
            "模型列表响应超过 8 MiB 上限，已列出内置目录"
        );

        // Unknown length: the cap must hold while reading chunk by chunk.
        let (endpoint, request) = test_http::spawn(|stream| {
            test_http::start_sse(stream)?;
            let block = vec![b' '; 1024 * 1024];
            for _ in 0..9 {
                test_http::sse_chunk(stream, &block)?;
            }
            Ok(())
        })?;
        let chunked = discover_provider_models(
            &client()?,
            &provider("openai", &format!("{endpoint}/v1"))?,
            Some("openai"),
            false,
        )
        .await;
        let _ = request.await?;
        assert!(!chunked.ok);
        assert_eq!(
            chunked.message,
            "模型列表响应超过 8 MiB 上限，已列出内置目录"
        );

        let (endpoint, request) = test_http::spawn(|stream| {
            stream.set_read_timeout(Some(Duration::from_secs(3)))?;
            let mut byte = [0];
            let _ = std::io::Read::read(stream, &mut byte);
            Ok(())
        })?;
        let slow = discover_with_deadline(
            &client()?,
            &provider("openai", &format!("{endpoint}/v1"))?,
            Some("openai"),
            false,
            Duration::from_millis(300),
        )
        .await;
        let _ = request.await?;
        assert!(!slow.ok);
        assert_eq!(slow.message, "获取模型列表超时（10 秒），已列出内置目录");
        assert!(slow.latency_ms < 2_000);
        Ok(())
    }

    #[tokio::test]
    async fn entries_are_sanitised_deduped_sorted_and_capped(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut data = vec![
            json!({"id":"  "}),
            json!({"id":"bad\u{7}id"}),
            json!({"id": "x".repeat(300)}),
            json!({"id":"dup","name":"First"}),
            json!({"id":"dup","name":"Second"}),
            json!({"id":" padded "}),
            json!({"id":7}),
        ];
        for index in 0..2100 {
            data.push(json!({"id": format!("m{index:04}")}));
        }
        let body = json!({"data": data}).to_string();
        let (endpoint, request) = test_http::script(vec![(200, body)])?;
        let outcome = discover_provider_models(
            &client()?,
            &provider("openai", &format!("{endpoint}/v1"))?,
            Some("openai"),
            false,
        )
        .await;
        request.await??;
        assert!(outcome.ok && outcome.truncated);
        assert_eq!(outcome.models.len(), MAX_MODELS);
        assert!(outcome.message.contains("截断"));
        let names: Vec<_> = outcome
            .models
            .iter()
            .map(|m| m.remote_name.as_str())
            .collect();
        assert!(names.windows(2).all(|pair| pair[0] <= pair[1]));
        assert!(!names
            .iter()
            .any(|name| name.trim().is_empty() || name.len() > 256));
        assert!(!names.contains(&"bad\u{7}id"));
        assert_eq!(names.iter().filter(|name| **name == "dup").count(), 1);
        Ok(())
    }
}
