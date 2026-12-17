//! Built-in vendor presets and protocol dialect resolution.

use std::collections::BTreeMap;

use pcs_core::{
    error::PcsError,
    schema::{
        AuthScheme, OpenAiApiMode, OpenAiDialectOverride, OpenAiSystemRole, OpenAiTokenField,
        ProviderProtocol, ProviderSpec, StructuredOutputMode,
    },
};
use reqwest::Url;

pub const DEFAULT_ANTHROPIC_VERSION: &str = "2023-06-01";
pub const DEFAULT_TIMEOUT_MS: u64 = 60_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenAiDialect {
    pub api_mode: OpenAiApiMode,
    pub system_role: OpenAiSystemRole,
    pub token_field: OpenAiTokenField,
    pub structured_mode: StructuredOutputMode,
    pub supports_stream_usage: bool,
    pub supports_temperature: bool,
    pub strip_reasoning_content: bool,
}

impl Default for OpenAiDialect {
    fn default() -> Self {
        Self {
            api_mode: OpenAiApiMode::ChatCompletions,
            system_role: OpenAiSystemRole::System,
            token_field: OpenAiTokenField::MaxTokens,
            structured_mode: StructuredOutputMode::JsonSchema,
            supports_stream_usage: true,
            supports_temperature: true,
            strip_reasoning_content: true,
        }
    }
}

impl OpenAiDialect {
    pub fn apply_override(&mut self, patch: &OpenAiDialectOverride) {
        if let Some(v) = patch.api_mode {
            self.api_mode = v;
        }
        if let Some(v) = patch.system_role {
            self.system_role = v;
        }
        if let Some(v) = patch.token_field {
            self.token_field = v;
        }
        if let Some(v) = patch.structured_mode {
            self.structured_mode = v;
        }
        if let Some(v) = patch.supports_stream_usage {
            self.supports_stream_usage = v;
        }
        if let Some(v) = patch.supports_temperature {
            self.supports_temperature = v;
        }
        if let Some(v) = patch.strip_reasoning_content {
            self.strip_reasoning_content = v;
        }
    }
}

#[derive(Clone)]
pub struct ResolvedProvider {
    pub preset: Option<String>,
    pub id: String,
    pub protocol: ProviderProtocol,
    pub endpoint: String,
    pub api_key_env: String,
    pub api_key: Option<String>,
    pub auth_required: bool,
    pub auth_scheme: AuthScheme,
    pub api_version: Option<String>,
    pub timeout_ms: u64,
    pub dialect: OpenAiDialect,
    pub extra_headers: BTreeMap<String, String>,
}

impl std::fmt::Debug for ResolvedProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedProvider")
            .field("id", &self.id)
            .field("protocol", &self.protocol)
            .field("auth_required", &self.auth_required)
            .field("auth_source", &self.auth_source())
            .finish_non_exhaustive()
    }
}

impl ResolvedProvider {
    pub(crate) fn env_api_key(&self) -> Option<String> {
        if self.api_key_env.trim().is_empty() {
            return None;
        }
        std::env::var(&self.api_key_env)
            .ok()
            .filter(|v| !v.trim().is_empty())
    }

    pub fn inline_api_key(&self) -> Option<&str> {
        self.api_key
            .as_deref()
            .map(str::trim)
            .filter(|key| !key.is_empty() && *key != "[redacted]")
    }

    pub fn auth_source(&self) -> &'static str {
        if self.env_api_key().is_some() {
            "env"
        } else if self.inline_api_key().is_some() {
            "inline"
        } else {
            "none"
        }
    }

    pub fn resolve_api_key(&self) -> Option<String> {
        self.env_api_key()
            .or_else(|| self.inline_api_key().map(str::to_owned))
    }

    pub fn is_credential_ready(&self) -> bool {
        self.protocol == ProviderProtocol::Mock
            || !self.auth_required
            || self.auth_source() != "none"
    }
}

#[derive(Clone, Copy)]
struct PresetTemplate {
    protocol: ProviderProtocol,
    endpoint: &'static str,
    api_key_env: &'static str,
    auth_required: bool,
    auth_scheme: AuthScheme,
    api_version: Option<&'static str>,
    timeout_ms: u64,
    api_mode: OpenAiApiMode,
    system_role: OpenAiSystemRole,
    token_field: OpenAiTokenField,
    structured_mode: StructuredOutputMode,
    supports_stream_usage: bool,
    supports_temperature: bool,
    strip_reasoning_content: bool,
}

/// How a preset enumerates its models.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelListing {
    Typesafe,
    OpenRouter,
    Openai,
    Anthropic,
    Gemini,
    Siliconflow,
    Mock,
    None,
}

impl ModelListing {
    pub fn as_key(&self) -> &'static str {
        match self {
            Self::Typesafe => "typesafe",
            Self::OpenRouter => "openrouter",
            Self::Openai => "openai",
            Self::Anthropic => "anthropic",
            Self::Gemini => "gemini",
            Self::Siliconflow => "siliconflow",
            Self::Mock => "mock",
            Self::None => "none",
        }
    }
}

/// Single source of truth for one preset: runtime template plus display metadata.
struct PresetDescriptor {
    id: &'static str,
    title: &'static str,
    description: &'static str,
    category: &'static str,
    variants: &'static [(&'static str, &'static str)],
    endpoint_placeholder: Option<&'static str>,
    kinds: &'static [&'static str],
    model_listing: ModelListing,
    docs_url: Option<&'static str>,
    template: PresetTemplate,
}

const OPENAI_CHAT: PresetTemplate = PresetTemplate {
    protocol: ProviderProtocol::OpenAiCompat,
    endpoint: "https://api.openai.com/v1",
    api_key_env: "PCS_LLM_API_KEY",
    auth_required: true,
    auth_scheme: AuthScheme::Bearer,
    api_version: None,
    timeout_ms: DEFAULT_TIMEOUT_MS,
    api_mode: OpenAiApiMode::ChatCompletions,
    system_role: OpenAiSystemRole::System,
    token_field: OpenAiTokenField::MaxCompletionTokens,
    structured_mode: StructuredOutputMode::JsonSchema,
    supports_stream_usage: true,
    supports_temperature: true,
    strip_reasoning_content: true,
};

const LOCAL_CHAT: PresetTemplate = PresetTemplate {
    api_key_env: "",
    auth_required: false,
    auth_scheme: AuthScheme::None,
    token_field: OpenAiTokenField::MaxTokens,
    ..OPENAI_CHAT
};

static PRESETS: [PresetDescriptor; 20] = [
    PresetDescriptor {
        id: "openai",
        title: "OpenAI",
        description: "OpenAI 官方 Chat Completions 接口，支持对话与向量嵌入",
        category: "vendor",
        variants: &[],
        endpoint_placeholder: None,
        kinds: &["chat", "embedding"],
        model_listing: ModelListing::Openai,
        docs_url: Some("https://platform.openai.com/docs/api-reference"),
        template: OPENAI_CHAT,
    },
    PresetDescriptor {
        id: "openai_responses",
        title: "OpenAI Responses",
        description: "OpenAI 官方 Responses 接口，使用 developer 角色承载系统提示",
        category: "vendor",
        variants: &[],
        endpoint_placeholder: None,
        kinds: &["chat", "embedding"],
        model_listing: ModelListing::Openai,
        docs_url: Some("https://platform.openai.com/docs/api-reference"),
        template: PresetTemplate {
            api_mode: OpenAiApiMode::Responses,
            system_role: OpenAiSystemRole::Developer,
            ..OPENAI_CHAT
        },
    },
    PresetDescriptor {
        id: "azure_openai",
        title: "Azure OpenAI",
        description: "Azure 部署的 OpenAI 模型，端点需包含资源名与部署名",
        category: "cloud",
        variants: &[],
        endpoint_placeholder: Some(
            "https://{resource}.openai.azure.com/openai/deployments/{deployment}",
        ),
        kinds: &["chat", "embedding"],
        model_listing: ModelListing::None,
        docs_url: Some("https://learn.microsoft.com/azure/ai-services/openai/"),
        template: PresetTemplate {
            endpoint: "",
            api_key_env: "AZURE_OPENAI_API_KEY",
            auth_scheme: AuthScheme::ApiKeyHeader,
            api_version: Some("2024-10-21"),
            ..OPENAI_CHAT
        },
    },
    PresetDescriptor {
        id: "anthropic",
        title: "Anthropic",
        description: "Anthropic 原生 Messages 接口，支持提示缓存断点",
        category: "vendor",
        variants: &[],
        endpoint_placeholder: None,
        kinds: &["chat"],
        model_listing: ModelListing::Anthropic,
        docs_url: Some("https://docs.anthropic.com/"),
        template: PresetTemplate {
            protocol: ProviderProtocol::Anthropic,
            endpoint: "https://api.anthropic.com/v1",
            api_key_env: "ANTHROPIC_API_KEY",
            auth_required: true,
            auth_scheme: AuthScheme::XApiKey,
            api_version: Some(DEFAULT_ANTHROPIC_VERSION),
            timeout_ms: DEFAULT_TIMEOUT_MS,
            ..OPENAI_CHAT
        },
    },
    PresetDescriptor {
        id: "gemini",
        title: "Google Gemini",
        description: "Gemini 原生 generateContent 与 embedContent 接口",
        category: "vendor",
        variants: &[],
        endpoint_placeholder: None,
        kinds: &["chat", "embedding"],
        model_listing: ModelListing::Gemini,
        docs_url: Some("https://ai.google.dev/gemini-api/docs"),
        template: PresetTemplate {
            protocol: ProviderProtocol::Gemini,
            endpoint: "https://generativelanguage.googleapis.com/v1beta",
            api_key_env: "GEMINI_API_KEY",
            auth_required: true,
            auth_scheme: AuthScheme::XGoogApiKey,
            api_version: None,
            timeout_ms: DEFAULT_TIMEOUT_MS,
            ..OPENAI_CHAT
        },
    },
    PresetDescriptor {
        id: "deepseek",
        title: "DeepSeek",
        description: "DeepSeek 官方 OpenAI 兼容接口",
        category: "vendor",
        variants: &[],
        endpoint_placeholder: None,
        kinds: &["chat"],
        model_listing: ModelListing::Openai,
        docs_url: Some("https://api-docs.deepseek.com/"),
        template: PresetTemplate {
            endpoint: "https://api.deepseek.com/v1",
            api_key_env: "DEEPSEEK_API_KEY",
            token_field: OpenAiTokenField::MaxTokens,
            structured_mode: StructuredOutputMode::JsonObject,
            ..OPENAI_CHAT
        },
    },
    PresetDescriptor {
        id: "moonshot",
        title: "Moonshot Kimi",
        description: "月之暗面 Kimi 开放平台 OpenAI 兼容接口，国内站与国际站密钥不通用",
        category: "vendor",
        variants: &[
            ("中国站", "https://api.moonshot.cn/v1"),
            ("国际站", "https://api.moonshot.ai/v1"),
        ],
        endpoint_placeholder: None,
        kinds: &["chat"],
        model_listing: ModelListing::Openai,
        docs_url: Some("https://platform.moonshot.cn/docs"),
        template: PresetTemplate {
            endpoint: "https://api.moonshot.cn/v1",
            api_key_env: "MOONSHOT_API_KEY",
            token_field: OpenAiTokenField::MaxTokens,
            structured_mode: StructuredOutputMode::JsonObject,
            ..OPENAI_CHAT
        },
    },
    PresetDescriptor {
        id: "zhipu",
        title: "智谱 GLM",
        description: "智谱开放平台 OpenAI 兼容接口，支持对话与 embedding-3 向量",
        category: "vendor",
        variants: &[
            ("开放平台", "https://open.bigmodel.cn/api/paas/v4"),
            ("Z.ai 国际站", "https://api.z.ai/api/paas/v4"),
        ],
        endpoint_placeholder: None,
        kinds: &["chat", "embedding"],
        model_listing: ModelListing::Openai,
        docs_url: Some("https://docs.bigmodel.cn/"),
        template: PresetTemplate {
            endpoint: "https://open.bigmodel.cn/api/paas/v4",
            api_key_env: "ZHIPUAI_API_KEY",
            token_field: OpenAiTokenField::MaxTokens,
            structured_mode: StructuredOutputMode::JsonObject,
            ..OPENAI_CHAT
        },
    },
    PresetDescriptor {
        id: "dashscope",
        title: "阿里云百炼",
        description: "DashScope 兼容模式接口，地域密钥不通用",
        category: "cloud",
        variants: &[
            (
                "中国（北京）",
                "https://dashscope.aliyuncs.com/compatible-mode/v1",
            ),
            (
                "国际（新加坡）",
                "https://dashscope-intl.aliyuncs.com/compatible-mode/v1",
            ),
        ],
        endpoint_placeholder: None,
        kinds: &["chat", "embedding"],
        model_listing: ModelListing::Openai,
        docs_url: Some("https://help.aliyun.com/zh/model-studio/"),
        template: PresetTemplate {
            endpoint: "https://dashscope.aliyuncs.com/compatible-mode/v1",
            api_key_env: "DASHSCOPE_API_KEY",
            token_field: OpenAiTokenField::MaxTokens,
            structured_mode: StructuredOutputMode::JsonObject,
            ..OPENAI_CHAT
        },
    },
    PresetDescriptor {
        id: "volcengine",
        title: "火山方舟",
        description: "火山引擎方舟 OpenAI 兼容接口，模型名可为推理接入点 ID",
        category: "cloud",
        variants: &[],
        endpoint_placeholder: None,
        kinds: &["chat", "embedding"],
        model_listing: ModelListing::Openai,
        docs_url: Some("https://www.volcengine.com/docs/82379"),
        template: PresetTemplate {
            endpoint: "https://ark.cn-beijing.volces.com/api/v3",
            api_key_env: "ARK_API_KEY",
            token_field: OpenAiTokenField::MaxTokens,
            structured_mode: StructuredOutputMode::JsonObject,
            ..OPENAI_CHAT
        },
    },
    PresetDescriptor {
        id: "minimax",
        title: "MiniMax",
        description: "MiniMax OpenAI 兼容接口，国内站与国际站分离",
        category: "vendor",
        variants: &[
            ("中国站", "https://api.minimaxi.com/v1"),
            ("国际站", "https://api.minimax.io/v1"),
        ],
        endpoint_placeholder: None,
        kinds: &["chat"],
        model_listing: ModelListing::Openai,
        docs_url: Some("https://platform.minimaxi.com/document"),
        template: PresetTemplate {
            endpoint: "https://api.minimaxi.com/v1",
            api_key_env: "MINIMAX_API_KEY",
            token_field: OpenAiTokenField::MaxTokens,
            structured_mode: StructuredOutputMode::PromptOnly,
            ..OPENAI_CHAT
        },
    },
    PresetDescriptor {
        id: "mistral",
        title: "Mistral AI",
        description: "Mistral 官方接口，模型列表含 embedding 能力标志",
        category: "vendor",
        variants: &[],
        endpoint_placeholder: None,
        kinds: &["chat", "embedding"],
        model_listing: ModelListing::Openai,
        docs_url: Some("https://docs.mistral.ai/"),
        template: PresetTemplate {
            endpoint: "https://api.mistral.ai/v1",
            api_key_env: "MISTRAL_API_KEY",
            token_field: OpenAiTokenField::MaxTokens,
            supports_stream_usage: false,
            ..OPENAI_CHAT
        },
    },
    PresetDescriptor {
        id: "xai",
        title: "xAI Grok",
        description: "xAI 官方 OpenAI 兼容 Chat Completions 接口",
        category: "vendor",
        variants: &[],
        endpoint_placeholder: None,
        kinds: &["chat"],
        model_listing: ModelListing::Openai,
        docs_url: Some("https://docs.x.ai/"),
        template: PresetTemplate {
            endpoint: "https://api.x.ai/v1",
            api_key_env: "XAI_API_KEY",
            token_field: OpenAiTokenField::MaxTokens,
            ..OPENAI_CHAT
        },
    },
    PresetDescriptor {
        id: "openrouter",
        title: "OpenRouter",
        description: "多厂商聚合网关，模型列表附带上下文与模态元数据",
        category: "aggregator",
        variants: &[],
        endpoint_placeholder: None,
        kinds: &["chat", "embedding"],
        model_listing: ModelListing::OpenRouter,
        docs_url: Some("https://openrouter.ai/docs"),
        template: PresetTemplate {
            endpoint: "https://openrouter.ai/api/v1",
            api_key_env: "OPENROUTER_API_KEY",
            token_field: OpenAiTokenField::MaxTokens,
            ..OPENAI_CHAT
        },
    },
    PresetDescriptor {
        id: "siliconflow",
        title: "SiliconFlow 硅基流动",
        description: "开源模型托管网关，模型列表可按 embedding 子类型筛选",
        category: "aggregator",
        variants: &[
            ("中国站", "https://api.siliconflow.cn/v1"),
            ("国际站", "https://api.siliconflow.com/v1"),
        ],
        endpoint_placeholder: None,
        kinds: &["chat", "embedding"],
        model_listing: ModelListing::Siliconflow,
        docs_url: Some("https://docs.siliconflow.cn/"),
        template: PresetTemplate {
            endpoint: "https://api.siliconflow.cn/v1",
            api_key_env: "SILICONFLOW_API_KEY",
            token_field: OpenAiTokenField::MaxTokens,
            structured_mode: StructuredOutputMode::JsonObject,
            ..OPENAI_CHAT
        },
    },
    PresetDescriptor {
        id: "ollama",
        title: "Ollama",
        description: "本机 Ollama 的 OpenAI 兼容端点，无需密钥",
        category: "local",
        variants: &[],
        endpoint_placeholder: None,
        kinds: &["chat", "embedding"],
        model_listing: ModelListing::Openai,
        docs_url: Some("https://docs.ollama.com/"),
        template: PresetTemplate {
            endpoint: "http://127.0.0.1:11434/v1",
            supports_stream_usage: false,
            ..LOCAL_CHAT
        },
    },
    PresetDescriptor {
        id: "vllm",
        title: "vLLM",
        description: "本地或自托管 vLLM OpenAI 兼容服务",
        category: "local",
        variants: &[],
        endpoint_placeholder: None,
        kinds: &["chat", "embedding"],
        model_listing: ModelListing::Openai,
        docs_url: Some("https://docs.vllm.ai/"),
        template: PresetTemplate {
            endpoint: "http://127.0.0.1:8000/v1",
            ..LOCAL_CHAT
        },
    },
    PresetDescriptor {
        id: "sglang",
        title: "SGLang",
        description: "本地或自托管 SGLang OpenAI 兼容服务",
        category: "local",
        variants: &[],
        endpoint_placeholder: None,
        kinds: &["chat", "embedding"],
        model_listing: ModelListing::Openai,
        docs_url: Some("https://docs.sglang.ai/"),
        template: PresetTemplate {
            endpoint: "http://127.0.0.1:30000/v1",
            ..LOCAL_CHAT
        },
    },
    PresetDescriptor {
        id: "typesafe_jev",
        title: "TypeSafe Jev",
        description: "System 1 判别模型专用协议，用于注意力与记忆保留快速判别",
        category: "vendor",
        variants: &[],
        endpoint_placeholder: None,
        kinds: &["judge"],
        model_listing: ModelListing::Typesafe,
        docs_url: Some("https://docs.typesafe.ai/"),
        template: PresetTemplate {
            protocol: ProviderProtocol::TypesafeJev,
            endpoint: "https://api.typesafe.ai/v1/systemone",
            api_key_env: "TYPESAFE_API_KEY",
            auth_required: true,
            auth_scheme: AuthScheme::Bearer,
            api_version: None,
            timeout_ms: 5_000,
            ..OPENAI_CHAT
        },
    },
    PresetDescriptor {
        id: "mock",
        title: "离线 Mock",
        description: "确定性本地驱动，不发起任何网络请求",
        category: "system",
        variants: &[],
        endpoint_placeholder: None,
        kinds: &["chat", "embedding", "judge"],
        model_listing: ModelListing::Mock,
        docs_url: None,
        template: PresetTemplate {
            protocol: ProviderProtocol::Mock,
            endpoint: "",
            api_key_env: "",
            auth_required: false,
            auth_scheme: AuthScheme::None,
            api_version: None,
            timeout_ms: 1_000,
            ..OPENAI_CHAT
        },
    },
];

fn find_preset(name: &str) -> Option<PresetTemplate> {
    PRESETS
        .iter()
        .find(|descriptor| descriptor.id == name)
        .map(|descriptor| descriptor.template)
}

pub(crate) fn preset_kinds(name: &str) -> Option<&'static [&'static str]> {
    PRESETS.iter().find(|p| p.id == name).map(|p| p.kinds)
}

/// Listing style a preset declares, if the preset exists.
pub fn preset_model_listing(name: &str) -> Option<ModelListing> {
    PRESETS
        .iter()
        .find(|descriptor| descriptor.id == name)
        .map(|descriptor| descriptor.model_listing)
}

/// Public preset metadata. This projection never resolves a credential.
pub fn preset_metadata() -> Vec<serde_json::Value> {
    PRESETS
        .iter()
        .map(|descriptor| {
            let tpl = &descriptor.template;
            let dialect = (tpl.protocol == ProviderProtocol::OpenAiCompat).then(|| {
                serde_json::json!({
                    "api_mode": tpl.api_mode,
                    "system_role": tpl.system_role,
                    "token_field": tpl.token_field,
                    "structured_mode": tpl.structured_mode,
                    "supports_stream_usage": tpl.supports_stream_usage,
                    "supports_temperature": tpl.supports_temperature,
                    "strip_reasoning_content": tpl.strip_reasoning_content,
                })
            });
            let variants: Vec<serde_json::Value> = descriptor
                .variants
                .iter()
                .map(|(label, endpoint)| serde_json::json!({"label": label, "endpoint": endpoint}))
                .collect();
            serde_json::json!({
                "id": descriptor.id,
                "title": descriptor.title,
                "description": descriptor.description,
                "category": descriptor.category,
                "protocol": tpl.protocol,
                "default_endpoint": tpl.endpoint,
                "endpoint_variants": variants,
                "endpoint_placeholder": descriptor.endpoint_placeholder,
                "default_api_key_env": tpl.api_key_env,
                "auth_required": tpl.auth_required,
                "auth_scheme": tpl.auth_scheme,
                "api_version": tpl.api_version,
                "timeout_ms": tpl.timeout_ms,
                "dialect": dialect,
                "kinds": descriptor.kinds,
                "model_listing": descriptor.model_listing.as_key(),
                "docs_url": descriptor.docs_url,
            })
        })
        .collect()
}

pub fn resolve_provider(spec: &ProviderSpec) -> Result<ResolvedProvider, PcsError> {
    if spec.id.trim().is_empty() {
        return Err(PcsError::Config("provider id must not be empty".into()));
    }
    let preset = match spec.preset.as_deref() {
        Some(name) => Some(
            find_preset(name)
                .ok_or_else(|| PcsError::Config(format!("unknown provider preset '{name}'")))?,
        ),
        None => None,
    };
    let protocol = spec
        .protocol
        .or_else(|| preset.map(|p| p.protocol))
        .unwrap_or(ProviderProtocol::OpenAiCompat);
    if let (Some(explicit), Some(tpl)) = (spec.protocol, preset) {
        if explicit != tpl.protocol {
            return Err(PcsError::Config(format!(
                "provider '{}' protocol disagrees with preset",
                spec.id
            )));
        }
    }

    let endpoint = spec
        .endpoint
        .clone()
        .or_else(|| preset.map(|p| p.endpoint.to_owned()))
        .unwrap_or_default();
    let api_key_env = spec
        .api_key_env
        .clone()
        .or_else(|| preset.map(|p| p.api_key_env.to_owned()))
        .unwrap_or_default();
    let auth_required = spec
        .auth_required
        .or_else(|| preset.map(|p| p.auth_required))
        .unwrap_or(protocol != ProviderProtocol::Mock);
    let auth_scheme = spec
        .auth_scheme
        .or_else(|| preset.map(|p| p.auth_scheme))
        .unwrap_or(match protocol {
            ProviderProtocol::Anthropic => AuthScheme::XApiKey,
            ProviderProtocol::Gemini => AuthScheme::XGoogApiKey,
            ProviderProtocol::Mock => AuthScheme::None,
            ProviderProtocol::OpenAiCompat | ProviderProtocol::TypesafeJev => AuthScheme::Bearer,
        });
    let api_version = spec
        .api_version
        .clone()
        .or_else(|| preset.and_then(|p| p.api_version.map(str::to_owned)));
    let timeout_ms = spec
        .timeout_ms
        .or_else(|| preset.map(|p| p.timeout_ms))
        .unwrap_or(DEFAULT_TIMEOUT_MS);
    if timeout_ms == 0 {
        return Err(PcsError::Config(format!(
            "provider '{}' timeout_ms must be positive",
            spec.id
        )));
    }
    let api_key = spec
        .api_key
        .as_deref()
        .map(str::trim)
        .filter(|key| !key.is_empty() && *key != "[redacted]")
        .map(str::to_owned);
    if auth_required
        && api_key_env.trim().is_empty()
        && api_key.is_none()
        && protocol != ProviderProtocol::Mock
    {
        return Err(PcsError::Config(format!(
            "provider '{}' requires api_key_env or api_key when auth_required = true",
            spec.id
        )));
    }
    if protocol != ProviderProtocol::Mock {
        validate_url(&spec.id, &endpoint)?;
    }
    if auth_scheme == AuthScheme::ApiKeyHeader && api_version.as_deref().unwrap_or("").is_empty() {
        return Err(PcsError::Config(format!(
            "provider '{}' with api_key_header requires api_version",
            spec.id
        )));
    }
    for header_name in spec.extra_headers.keys() {
        if header_name.trim().is_empty()
            || matches!(
                header_name.to_ascii_lowercase().as_str(),
                "authorization" | "x-api-key" | "x-goog-api-key" | "api-key"
            )
        {
            return Err(PcsError::Config(format!(
                "provider '{}' cannot put credentials in extra_headers; use api_key_env or api_key",
                spec.id
            )));
        }
    }

    let mut dialect = match preset {
        Some(p) => OpenAiDialect {
            api_mode: p.api_mode,
            system_role: p.system_role,
            token_field: p.token_field,
            structured_mode: p.structured_mode,
            supports_stream_usage: p.supports_stream_usage,
            supports_temperature: p.supports_temperature,
            strip_reasoning_content: p.strip_reasoning_content,
        },
        None => OpenAiDialect::default(),
    };
    if let Some(patch) = &spec.dialect {
        dialect.apply_override(patch);
    }

    Ok(ResolvedProvider {
        preset: spec.preset.clone(),
        id: spec.id.clone(),
        protocol,
        endpoint,
        api_key_env,
        api_key,
        auth_required,
        auth_scheme,
        api_version,
        timeout_ms,
        dialect,
        extra_headers: spec.extra_headers.clone(),
    })
}

fn validate_url(provider_id: &str, endpoint: &str) -> Result<(), PcsError> {
    let url = Url::parse(endpoint).map_err(|_| {
        PcsError::Config(format!("provider '{provider_id}' has invalid endpoint URL"))
    })?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(PcsError::Config(format!(
            "provider '{provider_id}' endpoint must be HTTP(S) without embedded credentials"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn environment_credentials_win_and_inline_values_stay_out_of_debug(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let spec: ProviderSpec = serde_json::from_value(serde_json::json!({
            "id":"local-test","preset":"openai","api_key_env":"","api_key":"inline-test-sentinel"
        }))?;
        let mut provider = resolve_provider(&spec)?;
        assert_eq!(provider.auth_source(), "inline");
        assert!(provider.is_credential_ready());
        assert!(provider.resolve_api_key().as_deref() == Some("inline-test-sentinel"));
        assert!(!format!("{spec:?} {provider:?}").contains("inline-test-sentinel"));
        provider.api_key_env = "PATH".into();
        assert_eq!(provider.auth_source(), "env");
        assert!(provider.resolve_api_key() == std::env::var("PATH").ok());
        Ok(())
    }

    #[test]
    fn presets_merge_with_user_overrides_and_reject_embedded_secrets() -> Result<(), PcsError> {
        let deepseek = resolve_provider(&ProviderSpec {
            display_name: None,
            id: "ds".into(),
            preset: Some("deepseek".into()),
            protocol: None,
            endpoint: Some("https://relay.example.com/v1".into()),
            api_key: None,
            api_key_env: None,
            auth_required: None,
            auth_scheme: None,
            api_version: None,
            timeout_ms: None,
            dialect: Some(OpenAiDialectOverride {
                structured_mode: Some(StructuredOutputMode::JsonSchema),
                ..Default::default()
            }),
            extra_headers: BTreeMap::new(),
        })?;
        assert_eq!(deepseek.protocol, ProviderProtocol::OpenAiCompat);
        assert_eq!(deepseek.endpoint, "https://relay.example.com/v1");
        assert_eq!(deepseek.api_key_env, "DEEPSEEK_API_KEY");
        assert_eq!(
            deepseek.dialect.structured_mode,
            StructuredOutputMode::JsonSchema
        );
        assert!(deepseek.dialect.strip_reasoning_content);

        let ollama = resolve_provider(&ProviderSpec {
            display_name: None,
            id: "local".into(),
            preset: Some("ollama".into()),
            protocol: None,
            endpoint: None,
            api_key: None,
            api_key_env: None,
            auth_required: None,
            auth_scheme: None,
            api_version: None,
            timeout_ms: None,
            dialect: None,
            extra_headers: BTreeMap::new(),
        })?;
        assert!(ollama.is_credential_ready());
        assert_eq!(ollama.auth_scheme, AuthScheme::None);

        let secret_header = resolve_provider(&ProviderSpec {
            display_name: None,
            id: "bad".into(),
            preset: Some("openai".into()),
            protocol: None,
            endpoint: None,
            api_key: None,
            api_key_env: None,
            auth_required: None,
            auth_scheme: None,
            api_version: None,
            timeout_ms: None,
            dialect: None,
            extra_headers: BTreeMap::from([("Authorization".into(), "Bearer secret".into())]),
        });
        assert!(matches!(secret_header, Err(PcsError::Config(_))));
        Ok(())
    }

    #[test]
    fn preset_projection_equals_contract_fixture() -> Result<(), Box<dyn std::error::Error>> {
        let path = format!(
            "{}/../../../webui/server/preset-catalog.json",
            env!("CARGO_MANIFEST_DIR")
        );
        let fixture: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(path)?)?;
        assert_eq!(serde_json::Value::Array(preset_metadata()), fixture);
        Ok(())
    }

    #[test]
    fn every_catalog_preset_resolves_and_declares_listing() -> Result<(), PcsError> {
        for item in preset_metadata() {
            let id = item["id"].as_str().unwrap_or_default().to_owned();
            assert!(preset_model_listing(&id).is_some(), "{id}");
            if id == "azure_openai" {
                continue;
            }
            let spec = ProviderSpec {
                id: "p".into(),
                preset: Some(id.clone()),
                api_key: Some("test-key".into()),
                api_key_env: Some(String::new()),
                ..ProviderSpec::default()
            };
            let resolved = resolve_provider(&spec)?;
            assert_eq!(
                resolved.endpoint,
                item["default_endpoint"].as_str().unwrap_or_default()
            );
        }
        let minimax = resolve_provider(&ProviderSpec {
            id: "m".into(),
            preset: Some("minimax".into()),
            api_key: Some("test-key".into()),
            ..ProviderSpec::default()
        })?;
        assert_eq!(
            minimax.dialect.structured_mode,
            StructuredOutputMode::PromptOnly
        );
        Ok(())
    }
}
