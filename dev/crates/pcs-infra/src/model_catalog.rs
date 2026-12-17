//! Built-in model registry, id heuristics and field-level merge for model discovery.
//!
//! Pure functions only: no I/O, no clock. Provider-reported facts always win over registry
//! facts, which win over id heuristics. Unknown stays `None`; it is never coerced to `false`.

use pcs_core::schema::{ModelKind, ProviderProtocol};
use serde::Serialize;

const MAX_REMOTE_NAME_CHARS: usize = 256;
const MAX_TEXT_CHARS: usize = 200;
const MAX_MODALITIES: usize = 16;
const MAX_MODALITY_CHARS: usize = 32;

/// Where a kind or a metadata bundle came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DataSource {
    Provider,
    Registry,
    Heuristic,
    Merged,
}

/// Facts a provider reported for one model, all optional and untrusted.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RawModel {
    pub remote_name: String,
    pub display_name: Option<String>,
    pub kind: Option<ModelKind>,
    pub unsupported_reason: Option<&'static str>,
    pub context_window: Option<u32>,
    pub max_output: Option<u32>,
    pub input_modalities: Vec<String>,
    pub output_modalities: Vec<String>,
    pub supports_tools: Option<bool>,
    pub supports_reasoning: Option<bool>,
    pub supports_structured_output: Option<bool>,
    pub dimension_param: Option<bool>,
    pub owned_by: Option<String>,
    pub created_unix_ms: Option<u64>,
    pub deprecated: Option<bool>,
}

/// One merged entry, serialised verbatim as an element of the discovery response.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct DiscoveredModel {
    pub remote_name: String,
    pub display_name: Option<String>,
    pub kind: Option<ModelKind>,
    pub kind_source: Option<DataSource>,
    pub unsupported_reason: Option<&'static str>,
    pub context_window: Option<u32>,
    pub max_output: Option<u32>,
    pub input_modalities: Vec<String>,
    pub output_modalities: Vec<String>,
    pub supports_tools: Option<bool>,
    pub supports_reasoning: Option<bool>,
    pub supports_structured_output: Option<bool>,
    pub default_dimension: Option<usize>,
    pub supported_dimensions: Vec<usize>,
    pub max_dimension: Option<usize>,
    pub dimension_param: Option<bool>,
    pub owned_by: Option<String>,
    pub created_unix_ms: Option<u64>,
    pub deprecated: Option<bool>,
    pub metadata_source: Option<DataSource>,
}

struct CatalogEntry {
    name: &'static str,
    kind: ModelKind,
    default_dimension: Option<usize>,
    supported_dimensions: &'static [usize],
    max_dimension: Option<usize>,
    dimension_param: Option<bool>,
    presets: &'static [&'static str],
}

const OPENAI_FAMILY: &[&str] = &["openai", "openai_responses", "azure_openai"];

static REGISTRY: [CatalogEntry; 11] = [
    CatalogEntry {
        name: "text-embedding-3-small",
        kind: ModelKind::Embedding,
        default_dimension: Some(1536),
        supported_dimensions: &[],
        max_dimension: Some(1536),
        dimension_param: Some(true),
        presets: OPENAI_FAMILY,
    },
    CatalogEntry {
        name: "text-embedding-3-large",
        kind: ModelKind::Embedding,
        default_dimension: Some(3072),
        supported_dimensions: &[],
        max_dimension: Some(3072),
        dimension_param: Some(true),
        presets: OPENAI_FAMILY,
    },
    CatalogEntry {
        name: "text-embedding-ada-002",
        kind: ModelKind::Embedding,
        default_dimension: Some(1536),
        supported_dimensions: &[],
        max_dimension: None,
        dimension_param: Some(false),
        presets: OPENAI_FAMILY,
    },
    CatalogEntry {
        name: "gemini-embedding-001",
        kind: ModelKind::Embedding,
        default_dimension: Some(3072),
        supported_dimensions: &[3072, 1536, 768],
        max_dimension: None,
        dimension_param: Some(true),
        presets: &["gemini"],
    },
    CatalogEntry {
        name: "qwen3-vl-embedding",
        kind: ModelKind::Embedding,
        default_dimension: Some(2560),
        supported_dimensions: &[2560, 2048, 1536, 1024, 768, 512, 256],
        max_dimension: None,
        dimension_param: Some(true),
        presets: &["dashscope"],
    },
    CatalogEntry {
        name: "text-embedding-v4",
        kind: ModelKind::Embedding,
        default_dimension: Some(1024),
        supported_dimensions: &[2048, 1536, 1024, 768, 512, 256, 128, 64],
        max_dimension: None,
        dimension_param: Some(true),
        presets: &["dashscope"],
    },
    CatalogEntry {
        name: "text-embedding-v3",
        kind: ModelKind::Embedding,
        default_dimension: Some(1024),
        supported_dimensions: &[],
        max_dimension: None,
        dimension_param: Some(true),
        presets: &["dashscope"],
    },
    CatalogEntry {
        name: "embedding-3",
        kind: ModelKind::Embedding,
        default_dimension: Some(2048),
        supported_dimensions: &[2048, 1024, 512, 256],
        max_dimension: None,
        dimension_param: Some(true),
        presets: &["zhipu"],
    },
    CatalogEntry {
        name: "mistral-embed",
        kind: ModelKind::Embedding,
        default_dimension: Some(1024),
        supported_dimensions: &[],
        max_dimension: None,
        dimension_param: Some(false),
        presets: &["mistral"],
    },
    CatalogEntry {
        name: "BAAI/bge-m3",
        kind: ModelKind::Embedding,
        default_dimension: Some(1024),
        supported_dimensions: &[],
        max_dimension: None,
        dimension_param: Some(false),
        presets: &["siliconflow"],
    },
    CatalogEntry {
        name: "jev-latest",
        kind: ModelKind::Judge,
        default_dimension: None,
        supported_dimensions: &[],
        max_dimension: None,
        dimension_param: None,
        presets: &["typesafe_jev"],
    },
];

fn last_segment(name: &str) -> &str {
    name.rsplit('/').next().unwrap_or(name)
}

/// Exact name first, then the case-insensitive last path segment.
fn registry_lookup(remote_name: &str) -> Option<&'static CatalogEntry> {
    REGISTRY
        .iter()
        .find(|entry| entry.name == remote_name)
        .or_else(|| {
            let wanted = last_segment(remote_name).to_ascii_lowercase();
            REGISTRY
                .iter()
                .find(|entry| last_segment(entry.name).to_ascii_lowercase() == wanted)
        })
}

/// Result of the id heuristic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Guess {
    Kind(ModelKind),
    Unsupported(&'static str),
}

/// Guess a kind from the model id alone. Results are always labelled `heuristic`.
pub fn heuristic_guess(remote_name: &str) -> Guess {
    let id = remote_name.to_ascii_lowercase();
    let has = |needles: &[&str]| needles.iter().any(|needle| id.contains(needle));
    if has(&["rerank"]) {
        Guess::Unsupported("rerank")
    } else if has(&["whisper", "transcribe", "tts", "speech"]) {
        Guess::Unsupported("audio")
    } else if has(&[
        "dall-e",
        "gpt-image",
        "imagen",
        "flux",
        "stable-diffusion",
        "kolors",
        "cogview",
        "wanx",
    ]) {
        Guess::Unsupported("image")
    } else if has(&["sora", "veo", "cogvideo"]) {
        Guess::Unsupported("video")
    } else if has(&["moderation"]) {
        Guess::Unsupported("moderation")
    } else if has(&["realtime"]) {
        Guess::Unsupported("realtime")
    } else if has(&[
        "embed",
        "bge-",
        "/bge",
        "e5-",
        "gte-",
        "m3e",
        "jina-embeddings",
    ]) {
        Guess::Kind(ModelKind::Embedding)
    } else {
        Guess::Kind(ModelKind::Chat)
    }
}

/// Fallback reason for a Gemini model that supports neither generation nor embedding.
pub fn unsupported_reason_for(remote_name: &str) -> &'static str {
    match heuristic_guess(remote_name) {
        Guess::Unsupported(reason) => reason,
        Guess::Kind(_) => "image",
    }
}

/// Merge provider facts with registry facts and heuristics, field by field.
pub fn merge(raw: RawModel) -> DiscoveredModel {
    let entry = registry_lookup(&raw.remote_name);
    let provider_metadata = raw.kind.is_some()
        || raw.context_window.is_some()
        || raw.max_output.is_some()
        || !raw.input_modalities.is_empty()
        || !raw.output_modalities.is_empty()
        || raw.supports_tools.is_some()
        || raw.supports_reasoning.is_some()
        || raw.supports_structured_output.is_some();
    let mut used_registry = false;
    let mut used_heuristic = false;

    let (kind, kind_source, unsupported_reason) = if let Some(kind) = raw.kind {
        (Some(kind), Some(DataSource::Provider), None)
    } else if let Some(reason) = raw.unsupported_reason {
        (None, Some(DataSource::Provider), Some(reason))
    } else if let Some(entry) = entry {
        used_registry = true;
        (Some(entry.kind), Some(DataSource::Registry), None)
    } else {
        used_heuristic = true;
        match heuristic_guess(&raw.remote_name) {
            Guess::Kind(kind) => (Some(kind), Some(DataSource::Heuristic), None),
            Guess::Unsupported(reason) => (None, Some(DataSource::Heuristic), Some(reason)),
        }
    };

    let mut model = DiscoveredModel {
        remote_name: raw.remote_name,
        display_name: raw.display_name,
        kind,
        kind_source,
        unsupported_reason,
        context_window: raw.context_window,
        max_output: raw.max_output,
        input_modalities: raw.input_modalities,
        output_modalities: raw.output_modalities,
        supports_tools: raw.supports_tools,
        supports_reasoning: raw.supports_reasoning,
        supports_structured_output: raw.supports_structured_output,
        dimension_param: raw.dimension_param,
        owned_by: raw.owned_by,
        created_unix_ms: raw.created_unix_ms,
        deprecated: raw.deprecated,
        ..DiscoveredModel::default()
    };
    // Dimension facts only exist in the registry and only apply to embedding models.
    if let Some(entry) = entry.filter(|entry| kind == Some(entry.kind)) {
        used_registry = true;
        if model.input_modalities.is_empty() && entry.name == "qwen3-vl-embedding" {
            model.input_modalities = ["text", "image", "video"].map(str::to_owned).to_vec();
        }
        model.default_dimension = entry.default_dimension;
        model.supported_dimensions = entry.supported_dimensions.to_vec();
        model.max_dimension = entry.max_dimension;
        if model.dimension_param.is_none() {
            model.dimension_param = entry.dimension_param;
        }
    }
    model.metadata_source = match (provider_metadata, used_registry, used_heuristic) {
        (false, false, false) => None,
        (true, false, false) => Some(DataSource::Provider),
        (false, true, false) => Some(DataSource::Registry),
        (false, false, true) => Some(DataSource::Heuristic),
        _ => Some(DataSource::Merged),
    };
    model
}

/// Built-in entries a preset offers when no live list is available.
pub fn catalog_models(preset: Option<&str>) -> Vec<DiscoveredModel> {
    let Some(preset) = preset else {
        return Vec::new();
    };
    let models = REGISTRY
        .iter()
        .filter(|entry| entry.presets.contains(&preset))
        .map(|entry| {
            merge(RawModel {
                remote_name: entry.name.to_owned(),
                ..RawModel::default()
            })
        })
        .collect();
    finalize(models).0
}

/// Preset used to pick built-in entries when a provider declares none.
pub fn default_catalog_preset(protocol: ProviderProtocol) -> Option<&'static str> {
    match protocol {
        ProviderProtocol::OpenAiCompat => Some("openai"),
        ProviderProtocol::Gemini => Some("gemini"),
        ProviderProtocol::TypesafeJev => Some("typesafe_jev"),
        ProviderProtocol::Anthropic | ProviderProtocol::Mock => None,
    }
}

/// Fixed entries for the mock protocol.
pub fn mock_models() -> Vec<DiscoveredModel> {
    let mut models = Vec::new();
    for (name, kind) in [
        ("mock-chat", ModelKind::Chat),
        ("mock-judge", ModelKind::Judge),
        ("mock-embed", ModelKind::Embedding),
    ] {
        let embedding = kind == ModelKind::Embedding;
        models.push(DiscoveredModel {
            remote_name: name.into(),
            kind: Some(kind),
            kind_source: Some(DataSource::Provider),
            default_dimension: embedding.then_some(1536),
            dimension_param: embedding.then_some(true),
            metadata_source: Some(DataSource::Provider),
            ..DiscoveredModel::default()
        });
    }
    models
}

fn clean_text(text: &str, limit: usize) -> Option<String> {
    let cleaned: String = text
        .trim()
        .chars()
        .filter(|ch| !ch.is_control())
        .take(limit)
        .collect();
    let cleaned = cleaned.trim().to_owned();
    (!cleaned.is_empty()).then_some(cleaned)
}

fn clean_modalities(list: Vec<String>) -> Vec<String> {
    let mut cleaned: Vec<String> = Vec::new();
    for item in list {
        let item = item.trim().to_ascii_lowercase();
        if item.is_empty()
            || item.chars().count() > MAX_MODALITY_CHARS
            || item.chars().any(char::is_control)
            || cleaned.contains(&item)
        {
            continue;
        }
        cleaned.push(item);
        if cleaned.len() == MAX_MODALITIES {
            break;
        }
    }
    cleaned
}

/// Normalise untrusted provider strings; `None` drops the entry entirely.
pub fn sanitize_raw(mut raw: RawModel) -> Option<RawModel> {
    let name = raw.remote_name.trim();
    if name.is_empty()
        || name.chars().count() > MAX_REMOTE_NAME_CHARS
        || name.chars().any(char::is_control)
    {
        return None;
    }
    raw.remote_name = name.to_owned();
    raw.display_name = raw
        .display_name
        .and_then(|text| clean_text(&text, MAX_TEXT_CHARS));
    raw.owned_by = raw
        .owned_by
        .and_then(|text| clean_text(&text, MAX_TEXT_CHARS));
    raw.input_modalities = clean_modalities(raw.input_modalities);
    raw.output_modalities = clean_modalities(raw.output_modalities);
    Some(raw)
}

/// Deduplicate by `remote_name`, sort (deprecated last) and cap at the response limit.
pub fn finalize(mut models: Vec<DiscoveredModel>) -> (Vec<DiscoveredModel>, bool) {
    models.sort_by(|a, b| {
        (a.deprecated == Some(true), &a.remote_name)
            .cmp(&(b.deprecated == Some(true), &b.remote_name))
    });
    models.dedup_by(|later, earlier| later.remote_name == earlier.remote_name);
    let truncated = models.len() > crate::protocols::discovery::MAX_MODELS;
    models.truncate(crate::protocols::discovery::MAX_MODELS);
    (models, truncated)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(name: &str) -> RawModel {
        RawModel {
            remote_name: name.into(),
            ..RawModel::default()
        }
    }

    #[test]
    fn registry_matches_exact_then_last_segment_case_insensitively() {
        let direct = merge(raw("text-embedding-3-small"));
        assert_eq!(direct.kind, Some(ModelKind::Embedding));
        assert_eq!(direct.kind_source, Some(DataSource::Registry));
        assert_eq!(direct.default_dimension, Some(1536));
        assert_eq!(direct.max_dimension, Some(1536));
        assert_eq!(direct.dimension_param, Some(true));
        assert_eq!(direct.metadata_source, Some(DataSource::Registry));

        let relayed = merge(raw("OpenAI/Text-Embedding-3-Large"));
        assert_eq!(relayed.default_dimension, Some(3072));
        let bge = merge(raw("BAAI/bge-m3"));
        assert_eq!(bge.dimension_param, Some(false));
        let gem = merge(raw("gemini-embedding-001"));
        assert_eq!(gem.supported_dimensions, vec![3072, 1536, 768]);
    }

    #[test]
    fn heuristics_only_fill_kind_and_are_labelled() {
        for (name, expected) in [
            ("gpt-4o", Guess::Kind(ModelKind::Chat)),
            ("Qwen3-Embedding-8B", Guess::Kind(ModelKind::Embedding)),
            ("intfloat/e5-large", Guess::Kind(ModelKind::Embedding)),
            ("jina-reranker-v2", Guess::Unsupported("rerank")),
            ("whisper-1", Guess::Unsupported("audio")),
            ("gpt-image-1", Guess::Unsupported("image")),
            ("sora-2", Guess::Unsupported("video")),
            ("omni-moderation-latest", Guess::Unsupported("moderation")),
            ("gpt-4o-realtime-preview", Guess::Unsupported("realtime")),
        ] {
            assert_eq!(heuristic_guess(name), expected, "{name}");
        }
        let guessed = merge(raw("some-embed-model"));
        assert_eq!(guessed.kind, Some(ModelKind::Embedding));
        assert_eq!(guessed.kind_source, Some(DataSource::Heuristic));
        assert_eq!(guessed.metadata_source, Some(DataSource::Heuristic));
        assert_eq!(guessed.default_dimension, None);
        let audio = merge(raw("whisper-1"));
        assert_eq!(
            (audio.kind, audio.unsupported_reason),
            (None, Some("audio"))
        );
    }

    #[test]
    fn provider_kind_is_never_overridden_and_sources_merge() {
        let chat_named_like_embedding = merge(RawModel {
            kind: Some(ModelKind::Chat),
            ..raw("text-embedding-3-small")
        });
        assert_eq!(chat_named_like_embedding.kind, Some(ModelKind::Chat));
        assert_eq!(
            chat_named_like_embedding.kind_source,
            Some(DataSource::Provider)
        );
        assert_eq!(chat_named_like_embedding.default_dimension, None);

        let merged = merge(RawModel {
            kind: Some(ModelKind::Embedding),
            context_window: Some(8192),
            ..raw("mistral-embed")
        });
        assert_eq!(merged.metadata_source, Some(DataSource::Merged));
        assert_eq!(merged.context_window, Some(8192));
        assert_eq!(merged.default_dimension, Some(1024));
        assert_eq!(merged.supports_tools, None);
    }

    #[test]
    fn sanitising_dedupes_sorts_and_drops_bad_names() {
        assert!(sanitize_raw(raw("  ")).is_none());
        assert!(sanitize_raw(raw("bad\u{7}name")).is_none());
        assert!(sanitize_raw(raw(&"x".repeat(257))).is_none());
        let cleaned = sanitize_raw(RawModel {
            display_name: Some(format!(" {} ", "名".repeat(300))),
            input_modalities: vec!["TEXT".into(), "text".into(), "x".repeat(33)],
            ..raw("  ok  ")
        })
        .expect("valid entry");
        assert_eq!(cleaned.remote_name, "ok");
        assert_eq!(cleaned.display_name.map(|n| n.chars().count()), Some(200));
        assert_eq!(cleaned.input_modalities, vec!["text".to_owned()]);

        let mut old = merge(raw("a-old"));
        old.deprecated = Some(true);
        let (models, truncated) =
            finalize(vec![merge(raw("b")), old, merge(raw("a")), merge(raw("b"))]);
        let names: Vec<_> = models.iter().map(|m| m.remote_name.as_str()).collect();
        assert_eq!(names, ["a", "b", "a-old"]);
        assert!(!truncated);
    }

    #[test]
    fn catalog_lists_only_entries_declared_for_the_preset() {
        let openai: Vec<_> = catalog_models(Some("openai"))
            .into_iter()
            .map(|model| model.remote_name)
            .collect();
        assert_eq!(
            openai,
            [
                "text-embedding-3-large",
                "text-embedding-3-small",
                "text-embedding-ada-002"
            ]
        );
        assert!(catalog_models(Some("anthropic")).is_empty());
        assert_eq!(
            catalog_models(Some("typesafe_jev"))[0].kind,
            Some(ModelKind::Judge)
        );
        assert_eq!(mock_models().len(), 3);
    }
}
