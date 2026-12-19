//! Value types shared by the state slots, routing planes and ports.

use std::{collections::BTreeMap, fmt, path::PathBuf, sync::Arc};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::{
    clock::{MonoMs, UnixMs},
    security::{ArenaCap, ArenaKey, ConfidentialityScope, IntegrityLevel, SecurityLabel},
};

macro_rules! shared_id {
    ($name:ident) => {
        #[derive(
            Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
        )]
        pub struct $name(pub Arc<str>);

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self(Arc::from(value))
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_ref())
            }
        }
    };
}

shared_id!(EntityId);
shared_id!(TrackId);
shared_id!(ActionId);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Gear {
    Gear0,
    Gear1,
    Gear2,
    Gear3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PerceptOriginClass {
    External,
    InternalDmn,
    InternalIntrospection,
}

/// Opaque reference minted at ingress. Bytes stay outside core queues and snapshots.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct MediaRef {
    pub id: Uuid,
    pub media_type: String,
}

/// Wire-only ingress data. Published states contain only MediaRef.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaUpload {
    pub media_type: String,
    pub data_base64: String,
}

/// Unstamped intake. Only the router attaches a sequence.
#[derive(Debug, Clone)]
pub struct Percept {
    pub attachments: Vec<MediaRef>,
    pub percept_id: Uuid,
    pub sender_anchor: Option<String>,
    pub origin_class: PerceptOriginClass,
    pub label: SecurityLabel,
    pub content: String,
    pub mono_ts: MonoMs,
    pub unix_ts: UnixMs,
}

/// Host-classified production path. This does not raise source integrity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum ObservationKind {
    #[default]
    Direct,
    Relay,
    Transcript,
    Signal,
    Report,
}

impl ObservationKind {
    pub fn direct(&self) -> bool {
        *self == Self::Direct
    }

    pub fn provenance(self) -> Option<&'static str> {
        match self {
            Self::Direct => None,
            Self::Relay => Some("转述或引用"),
            Self::Transcript => Some("通话转写"),
            Self::Signal => Some("通信信令"),
            Self::Report => Some("插件报告"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StampedPercept {
    #[serde(default, skip_serializing_if = "ObservationKind::direct")]
    pub observation_kind: ObservationKind,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<MediaRef>,
    pub percept_id: Uuid,
    pub arena_key: ArenaKey,
    pub arena_seq: u64,
    pub sender_anchor: Option<String>,
    pub origin_class: PerceptOriginClass,
    pub label: SecurityLabel,
    pub content: String,
    pub mono_ts: MonoMs,
    pub unix_ts: UnixMs,
}

#[derive(Debug, Clone)]
pub struct ConsciousWave {
    pub identity: Option<Arc<crate::agency::IdentityEvidence>>,
    /// A reviewed thought may be broadcast without any effect.
    pub deliberation: Option<crate::agency::Deliberation>,
    pub wave_id: Uuid,
    pub arena_cap: ArenaCap,
    pub effective_label: SecurityLabel,
    pub gear: Gear,
    pub needs_deep_recall: bool,
    pub trigger_seq: u64,
    pub trigger_tail: Arc<[TurnEntry]>,
    pub actions: Vec<ActionEnvelope>,
    pub mono_ts: MonoMs,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActionDescriptor {
    pub action_id: ActionId,
    pub description: String,
    pub parameters_schema: Value,
    pub min_integrity: IntegrityLevel,
    pub track_id: Option<TrackId>,
}

impl ActionDescriptor {
    /// A parameter-free signature cannot satisfy a required argument.
    pub fn requires_arguments(&self) -> bool {
        self.parameters_schema
            .get("required")
            .and_then(Value::as_array)
            .is_some_and(|keys| !keys.is_empty())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActionEnvelope {
    pub task_id: Uuid,
    pub action_id: ActionId,
    pub track_id: Option<TrackId>,
    pub args: Value,
    pub cancel_tasks: Vec<Uuid>,
}

#[derive(Debug, Clone)]
pub struct ArenaTrackView {
    pub arena_key: ArenaKey,
    pub clearance: ConfidentialityScope,
    pub tracks: Arc<[TrackId]>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PerformativeSegment {
    pub text: String,
    pub affect_tag: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentAck {
    pub delivered: bool,
    pub delivered_mono_ts: MonoMs,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveryReceipt {
    pub delivered_segments: Vec<PerformativeSegment>,
    pub interrupted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActionExecutionReport {
    pub delivery: Option<DeliveryReceipt>,
    pub tool_output: Option<ToolOutput>,
    pub summary: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifiedOutcome {
    pub cancelled: bool,
    pub task_id: Uuid,
    pub arena_key: ArenaKey,
    pub trigger_seq: u64,
    pub label: SecurityLabel,
    pub succeeded: bool,
    pub report: Option<ActionExecutionReport>,
    pub mono_ts: MonoMs,
    pub unix_ts: UnixMs,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct RootDrives {
    pub energy: f64,
    pub certainty: f64,
    pub competence: f64,
    pub affiliation: f64,
}

impl From<[f64; 4]> for RootDrives {
    fn from([energy, certainty, competence, affiliation]: [f64; 4]) -> Self {
        Self {
            energy,
            certainty,
            competence,
            affiliation,
        }
    }
}

impl From<RootDrives> for [f64; 4] {
    fn from(drives: RootDrives) -> Self {
        [
            drives.energy,
            drives.certainty,
            drives.competence,
            drives.affiliation,
        ]
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct CognitiveModulators {
    pub arousal: f64,
    pub selection_threshold: f64,
    pub resolution_level: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmotionTrace {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evaluation: Option<EventValue>,
    pub causal_summary: String,
    pub origin_label: SecurityLabel,
    pub created_mono_ms: MonoMs,
    pub initial_intensity: f64,
    pub half_life_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TemporalGoal {
    #[serde(default)]
    pub progress: GoalProgress,
    pub description: String,
    pub target_entity_id: Option<EntityId>,
    pub origin_label: SecurityLabel,
    pub due_unix_ms: Option<UnixMs>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MindState {
    #[serde(default)]
    pub agency: Arc<crate::agency::Agency>,
    #[serde(default)]
    pub slow_fatigue: f64,
    #[serde(default)]
    pub interactions: Arc<crate::feedback::InteractionHistory>,
    pub root_drives: RootDrives,
    pub modulators: CognitiveModulators,
    pub emotion_traces: Arc<[EmotionTrace]>,
    pub temporal_goals: Arc<[TemporalGoal]>,
    pub updated_mono_ms: MonoMs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TurnRole {
    User,
    Assistant,
    Tool,
    Summary,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TurnEntry {
    #[serde(default, skip_serializing_if = "ObservationKind::direct")]
    pub observation_kind: ObservationKind,
    /// Stable source event if attested by ingress. Absent for generated,
    /// internal and legacy turns. Never sent as model-authored provenance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<MediaRef>,
    pub arena_seq: u64,
    pub role: TurnRole,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_anchor: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub interrupted: bool,
    /// Produced by an internal stimulus (idle DMN, due reminder or introspection).
    /// It keeps the arena sequence contiguous but never enters dialogue history,
    /// retained episodes or compaction input. Older checkpoints omit it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub internal: bool,
    pub content: String,
    pub label: SecurityLabel,
    pub unix_ts: UnixMs,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EntityFacet {
    pub trust: f64,
    pub warmth: f64,
    pub facet_summary: String,
    pub updated_unix_ms: UnixMs,
}

#[derive(Debug, Clone)]
pub struct Entity {
    pub entity_id: EntityId,
    pub canonical_name: String,
    pub aliases: Vec<String>,
    pub hard_anchors: BTreeMap<String, String>,
    pub baseline_style: String,
    pub public_profile: String,
    pub scoped_facets: BTreeMap<ConfidentialityScope, EntityFacet>,
}

impl Entity {
    /// Imported anchors may already include the medium. Every consumer must
    /// reserve both spellings, including when checking a live profile edit.
    pub fn anchor_spellings(&self) -> impl Iterator<Item = String> + '_ {
        self.hard_anchors
            .iter()
            .flat_map(|(medium, raw)| [raw.clone(), format!("{medium}:{raw}")])
    }
    pub fn visible_facets<'a>(
        &'a self,
        clearance: &'a ConfidentialityScope,
    ) -> impl Iterator<Item = (&'a ConfidentialityScope, &'a EntityFacet)> + 'a {
        self.scoped_facets
            .iter()
            .filter(move |(scope, _)| scope.can_flow_to(clearance))
    }
}

#[derive(Debug, Clone, Default)]
pub struct ArenaContextSnapshot {
    pub arena_seq: u64,
    pub frozen_turns: Arc<[TurnEntry]>,
    pub entities: BTreeMap<EntityId, Arc<Entity>>,
    pub inferred_other_state: Option<InferredOtherState>,
}

impl ArenaContextSnapshot {
    /// Only currently mounted senders. An observed fallback cannot shadow a
    /// registered profile; two matching profiles never select by map order.
    pub fn speaker<'a>(
        &'a self,
        clearance: &'a ConfidentialityScope,
        anchor: &str,
    ) -> Option<&'a Entity> {
        let mut observed = None;
        let mut registered = None;
        for entity in self.visible_entities(clearance) {
            if entity.entity_id.as_ref().starts_with("obs:") {
                if entity
                    .hard_anchors
                    .get("observed")
                    .is_some_and(|raw| raw == anchor)
                {
                    observed = Some(entity.as_ref());
                }
            } else if entity.anchor_spellings().any(|s| s == anchor)
                && registered.replace(entity.as_ref()).is_some()
            {
                return None;
            }
        }
        registered.or(observed)
    }
    /// An observed name is itself derived from a labelled external identity.
    /// Known profiles can expose their public card independently of private facets.
    pub fn visible_entities<'a>(
        &'a self,
        clearance: &'a ConfidentialityScope,
    ) -> impl Iterator<Item = &'a Arc<Entity>> + 'a {
        self.entities.values().filter(move |entity| {
            !entity.entity_id.as_ref().starts_with("obs:")
                || self.frozen_turns.iter().any(|turn| {
                    turn.role == TurnRole::User
                        && turn.sender_anchor.as_ref() == Some(&entity.canonical_name)
                        && turn.label.can_flow_to(clearance)
                })
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct InferredOtherState {
    pub entity_id: Option<EntityId>,
    pub baseline_deviation: f64,
    pub description: String,
    pub label: SecurityLabel,
}

#[derive(Debug, Clone)]
pub struct RunningTask {
    pub activity: Option<ActivityState>,
    pub task_id: Uuid,
    pub arena_key: ArenaKey,
    pub action_id: ActionId,
    pub track_id: Option<TrackId>,
    pub label: SecurityLabel,
    pub started_mono_ms: MonoMs,
}

#[derive(Debug, Clone, Default)]
pub struct ExecutionState {
    pub methods: Arc<BTreeMap<ArenaKey, BTreeMap<ActionId, crate::practice::Method>>>,
    pub action_space: BTreeMap<ArenaKey, Arc<[ActionDescriptor]>>,
    pub running_tasks: BTreeMap<Uuid, RunningTask>,
}

#[derive(Debug, Clone)]
pub struct RuntimeSnapshot {
    pub config: RuntimeConfig,
    pub persona: PersonaManifest,
    pub seeds: SeedLoreFile,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeConfig {
    pub schema_version: String,
    pub active_persona: PathBuf,
    pub seed_lore_file: PathBuf,
    pub sqlite_path: PathBuf,
    pub config_debounce_ms: u64,
    #[serde(default)]
    pub models_file: Option<PathBuf>,
    pub control_plane: ControlPlaneConfig,
    pub qos: QoSConfig,
    pub system_one: SystemOneConfig,
    #[serde(default)]
    pub system_two: Option<SystemTwoConfig>,
    #[serde(default)]
    pub embedding: Option<EmbeddingConfig>,
    #[serde(default)]
    pub model_routing: ModelRoutingConfig,
}

impl RuntimeConfig {
    pub fn effective_embedding_dimension(&self) -> Option<usize> {
        if let Some(route) = self.model_routing.route_for(&ModelTaskRole::MemoryEmbedder) {
            for model_id in &route.models {
                if let Some(dim) = self
                    .model_routing
                    .models
                    .iter()
                    .find(|m| m.id == *model_id)
                    .and_then(|m| m.dimension)
                {
                    return Some(dim);
                }
            }
        }
        self.embedding.as_ref().map(|e| e.dimension)
    }

    /// Build a unified three-layer routing table even when only legacy
    /// `[system_one]` / `[system_two]` / `[embedding]` sections are provided.
    pub fn effective_model_routing(&self) -> ModelRoutingConfig {
        if !self.model_routing.is_empty() {
            return self.model_routing.clone();
        }
        let mut providers = Vec::new();
        let mut models = Vec::new();
        let mut routes = BTreeMap::new();

        let s1_provider_id = "legacy_system_one";
        let s1_protocol = match self.system_one.provider {
            SystemOneProvider::TypesafeJev => ProviderProtocol::TypesafeJev,
            SystemOneProvider::FallbackFast | SystemOneProvider::Mock => ProviderProtocol::Mock,
        };
        providers.push(ProviderSpec {
            display_name: None,
            id: s1_provider_id.into(),
            preset: None,
            protocol: Some(s1_protocol),
            endpoint: (!self.system_one.endpoint.is_empty())
                .then(|| self.system_one.endpoint.clone()),
            api_key: None,
            api_key_env: Some(self.system_one.api_key_env.clone()),
            auth_required: Some(self.system_one.provider == SystemOneProvider::TypesafeJev),
            auth_scheme: Some(AuthScheme::Bearer),
            api_version: None,
            timeout_ms: Some(5_000),
            dialect: None,
            extra_headers: BTreeMap::new(),
        });
        models.push(ModelSpec {
            kind: None,
            display_name: None,
            request_dimension: None,
            metadata: None,
            id: "legacy_judge".into(),
            provider: s1_provider_id.into(),
            remote_name: if self.system_one.model.is_empty() {
                "jev-latest".into()
            } else {
                self.system_one.model.clone()
            },
            capabilities: vec![ModelCapability::SystemOne],
            dimension: None,
            temperature: None,
            max_output_tokens: None,
        });
        let s1_models = if self.system_one.provider == SystemOneProvider::TypesafeJev {
            vec!["legacy_judge".into()]
        } else {
            Vec::new()
        };
        routes.insert(
            ModelTaskRole::AttentionJudge.as_key().into(),
            TaskRouteSpec {
                models: s1_models.clone(),
                fallback_to_offline: true,
                temperature: None,
                max_output_tokens: None,
            },
        );
        routes.insert(
            ModelTaskRole::MemoryRetentionJudge.as_key().into(),
            TaskRouteSpec {
                models: s1_models,
                fallback_to_offline: true,
                temperature: None,
                max_output_tokens: None,
            },
        );

        if let Some(s2) = &self.system_two {
            for (slot, cfg, tasks) in [
                (
                    "deliberative",
                    &s2.tiers.deliberative,
                    &[
                        ModelTaskRole::ExecutivePlanner,
                        ModelTaskRole::IntrospectionReviewer,
                    ][..],
                ),
                (
                    "expressive",
                    &s2.tiers.expressive,
                    &[ModelTaskRole::LanguageSpeaker][..],
                ),
                (
                    "fast_utility",
                    &s2.tiers.fast_utility,
                    &[ModelTaskRole::SkillPlanner, ModelTaskRole::MemoryCompactor][..],
                ),
            ] {
                let pid = format!("legacy_{slot}_provider");
                let mid = format!("legacy_{slot}_model");
                providers.push(ProviderSpec {
                    display_name: None,
                    id: pid.clone(),
                    preset: Some("openai".into()),
                    protocol: Some(ProviderProtocol::OpenAiCompat),
                    endpoint: Some(cfg.endpoint.clone()),
                    api_key: None,
                    api_key_env: Some(cfg.api_key_env.clone()),
                    auth_required: Some(true),
                    auth_scheme: Some(AuthScheme::Bearer),
                    api_version: None,
                    timeout_ms: Some(120_000),
                    dialect: None,
                    extra_headers: BTreeMap::new(),
                });
                models.push(ModelSpec {
                    kind: None,
                    display_name: None,
                    request_dimension: None,
                    metadata: None,
                    id: mid.clone(),
                    provider: pid,
                    remote_name: cfg.model.clone(),
                    capabilities: vec![
                        ModelCapability::Text,
                        ModelCapability::Streaming,
                        ModelCapability::StructuredJson,
                    ],
                    dimension: None,
                    temperature: None,
                    max_output_tokens: None,
                });
                for task in tasks {
                    routes.insert(
                        task.as_key().into(),
                        TaskRouteSpec {
                            models: vec![mid.clone()],
                            fallback_to_offline: true,
                            temperature: None,
                            max_output_tokens: None,
                        },
                    );
                }
            }
        }

        if let Some(embed) = &self.embedding {
            let protocol = match embed.provider {
                EmbeddingProvider::OpenaiCompat => ProviderProtocol::OpenAiCompat,
                EmbeddingProvider::Mock => ProviderProtocol::Mock,
            };
            providers.push(ProviderSpec {
                display_name: None,
                id: "legacy_embed_provider".into(),
                preset: (embed.provider == EmbeddingProvider::OpenaiCompat)
                    .then(|| "openai".into()),
                protocol: Some(protocol),
                endpoint: (!embed.endpoint.is_empty()).then(|| embed.endpoint.clone()),
                api_key: None,
                api_key_env: Some(embed.api_key_env.clone()),
                auth_required: Some(embed.provider == EmbeddingProvider::OpenaiCompat),
                auth_scheme: Some(AuthScheme::Bearer),
                api_version: None,
                timeout_ms: Some(30_000),
                dialect: None,
                extra_headers: BTreeMap::new(),
            });
            models.push(ModelSpec {
                kind: None,
                display_name: None,
                request_dimension: None,
                metadata: None,
                id: "legacy_embed_model".into(),
                provider: "legacy_embed_provider".into(),
                remote_name: if embed.model.is_empty() {
                    "text-embedding-3-small".into()
                } else {
                    embed.model.clone()
                },
                capabilities: vec![ModelCapability::Embedding],
                dimension: Some(embed.dimension),
                temperature: None,
                max_output_tokens: None,
            });
            let embed_models = if embed.provider == EmbeddingProvider::OpenaiCompat {
                vec!["legacy_embed_model".into()]
            } else {
                Vec::new()
            };
            routes.insert(
                ModelTaskRole::MemoryEmbedder.as_key().into(),
                TaskRouteSpec {
                    models: embed_models,
                    fallback_to_offline: true,
                    temperature: None,
                    max_output_tokens: None,
                },
            );
        }

        ModelRoutingConfig {
            providers,
            models,
            routes,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderProtocol {
    OpenAiCompat,
    Anthropic,
    Gemini,
    TypesafeJev,
    Mock,
}

impl ProviderProtocol {
    pub fn as_key(&self) -> &'static str {
        match self {
            Self::OpenAiCompat => "open_ai_compat",
            Self::Anthropic => "anthropic",
            Self::Gemini => "gemini",
            Self::TypesafeJev => "typesafe_jev",
            Self::Mock => "mock",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpenAiApiMode {
    ChatCompletions,
    Responses,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpenAiSystemRole {
    System,
    Developer,
    InlineUser,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpenAiTokenField {
    MaxTokens,
    MaxCompletionTokens,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StructuredOutputMode {
    JsonSchema,
    JsonObject,
    PromptOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthScheme {
    Bearer,
    ApiKeyHeader,
    XGoogApiKey,
    XApiKey,
    None,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenAiDialectOverride {
    #[serde(default)]
    pub api_mode: Option<OpenAiApiMode>,
    #[serde(default)]
    pub system_role: Option<OpenAiSystemRole>,
    #[serde(default)]
    pub token_field: Option<OpenAiTokenField>,
    #[serde(default)]
    pub structured_mode: Option<StructuredOutputMode>,
    #[serde(default)]
    pub supports_stream_usage: Option<bool>,
    #[serde(default)]
    pub supports_temperature: Option<bool>,
    #[serde(default)]
    pub strip_reasoning_content: Option<bool>,
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderSpec {
    pub id: String,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub preset: Option<String>,
    #[serde(default)]
    pub protocol: Option<ProviderProtocol>,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub api_key_env: Option<String>,
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub auth_required: Option<bool>,
    #[serde(default)]
    pub auth_scheme: Option<AuthScheme>,
    #[serde(default)]
    pub api_version: Option<String>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub dialect: Option<OpenAiDialectOverride>,
    #[serde(default)]
    pub extra_headers: BTreeMap<String, String>,
}

impl std::fmt::Debug for ProviderSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderSpec")
            .field("id", &self.id)
            .field("preset", &self.preset)
            .field("protocol", &self.protocol)
            .field("api_key_env", &self.api_key_env)
            .field("inline_configured", &self.api_key.is_some())
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelCapability {
    ImageInput,
    Text,
    Streaming,
    StructuredJson,
    PromptCacheBreakpoint,
    Embedding,
    SystemOne,
}

/// First-class model category. Task roles only declare which kinds they accept.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelKind {
    Chat,
    Embedding,
    Judge,
}

impl ModelKind {
    pub const ALL: [ModelKind; 3] = [ModelKind::Chat, ModelKind::Embedding, ModelKind::Judge];

    pub fn as_key(&self) -> &'static str {
        match self {
            Self::Chat => "chat",
            Self::Embedding => "embedding",
            Self::Judge => "judge",
        }
    }

    /// Protocols a provider may speak to host a model of this kind.
    pub fn protocols(&self) -> &'static [ProviderProtocol] {
        match self {
            Self::Chat => &[
                ProviderProtocol::OpenAiCompat,
                ProviderProtocol::Anthropic,
                ProviderProtocol::Gemini,
                ProviderProtocol::Mock,
            ],
            Self::Embedding => &[
                ProviderProtocol::OpenAiCompat,
                ProviderProtocol::Gemini,
                ProviderProtocol::Mock,
            ],
            Self::Judge => &[ProviderProtocol::TypesafeJev, ProviderProtocol::Mock],
        }
    }
}

impl fmt::Display for ModelKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_key())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetadataSource {
    Provider,
    Registry,
    Heuristic,
    Manual,
}

/// Informational snapshot only; runtime behaviour never depends on it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelMetadata {
    #[serde(default)]
    pub context_window: Option<u32>,
    #[serde(default)]
    pub max_output: Option<u32>,
    #[serde(default)]
    pub input_modalities: Vec<String>,
    #[serde(default)]
    pub output_modalities: Vec<String>,
    #[serde(default)]
    pub supports_tools: Option<bool>,
    #[serde(default)]
    pub supports_reasoning: Option<bool>,
    #[serde(default)]
    pub supports_structured_output: Option<bool>,
    #[serde(default)]
    pub supported_dimensions: Vec<usize>,
    #[serde(default)]
    pub max_dimension: Option<usize>,
    #[serde(default)]
    pub source: Option<MetadataSource>,
    #[serde(default)]
    pub fetched_at_unix_ms: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ModelSpec {
    pub id: String,
    pub provider: String,
    pub remote_name: String,
    #[serde(default)]
    pub kind: Option<ModelKind>,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub capabilities: Vec<ModelCapability>,
    #[serde(default)]
    pub dimension: Option<usize>,
    #[serde(default)]
    pub request_dimension: Option<bool>,
    #[serde(default)]
    pub temperature: Option<f64>,
    #[serde(default)]
    pub max_output_tokens: Option<u32>,
    #[serde(default)]
    pub metadata: Option<ModelMetadata>,
}

impl ModelSpec {
    /// Explicit kind, else inferred from the legacy protocol/capability shape.
    pub fn effective_kind(&self, protocol: ProviderProtocol) -> ModelKind {
        if let Some(kind) = self.kind {
            return kind;
        }
        if protocol == ProviderProtocol::TypesafeJev {
            return ModelKind::Judge;
        }
        if self.capabilities.contains(&ModelCapability::Embedding)
            && !self.capabilities.contains(&ModelCapability::Text)
        {
            return ModelKind::Embedding;
        }
        ModelKind::Chat
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelTaskRole {
    AttentionJudge,
    ExecutivePlanner,
    LanguageSpeaker,
    SkillPlanner,
    MemoryRetentionJudge,
    MemoryCompactor,
    MemoryEmbedder,
    IntrospectionReviewer,
    Custom(Arc<str>),
}

impl ModelTaskRole {
    pub fn as_key(&self) -> &str {
        match self {
            Self::AttentionJudge => "attention_judge",
            Self::ExecutivePlanner => "executive_planner",
            Self::LanguageSpeaker => "language_speaker",
            Self::SkillPlanner => "skill_planner",
            Self::MemoryRetentionJudge => "memory_retention_judge",
            Self::MemoryCompactor => "memory_compactor",
            Self::MemoryEmbedder => "memory_embedder",
            Self::IntrospectionReviewer => "introspection_reviewer",
            Self::Custom(name) => name.as_ref(),
        }
    }

    /// Kinds a route for this role may reference; `None` means unconstrained.
    pub fn accepted_kinds(&self) -> Option<&'static [ModelKind]> {
        match self {
            Self::AttentionJudge | Self::MemoryRetentionJudge => {
                Some(&[ModelKind::Judge, ModelKind::Chat])
            }
            Self::ExecutivePlanner
            | Self::LanguageSpeaker
            | Self::SkillPlanner
            | Self::MemoryCompactor
            | Self::IntrospectionReviewer => Some(&[ModelKind::Chat]),
            Self::MemoryEmbedder => Some(&[ModelKind::Embedding]),
            Self::Custom(_) => None,
        }
    }

    /// Declaration-order list of the built-in roles.
    pub fn builtin() -> [ModelTaskRole; 8] {
        [
            Self::AttentionJudge,
            Self::ExecutivePlanner,
            Self::LanguageSpeaker,
            Self::SkillPlanner,
            Self::MemoryRetentionJudge,
            Self::MemoryCompactor,
            Self::MemoryEmbedder,
            Self::IntrospectionReviewer,
        ]
    }

    pub fn from_key(key: &str) -> Self {
        match key {
            "attention_judge" => Self::AttentionJudge,
            "executive_planner" => Self::ExecutivePlanner,
            "language_speaker" => Self::LanguageSpeaker,
            "skill_planner" => Self::SkillPlanner,
            "memory_retention_judge" => Self::MemoryRetentionJudge,
            "memory_compactor" => Self::MemoryCompactor,
            "memory_embedder" => Self::MemoryEmbedder,
            "introspection_reviewer" => Self::IntrospectionReviewer,
            other => Self::Custom(Arc::from(other)),
        }
    }
}

impl fmt::Display for ModelTaskRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_key())
    }
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskRouteSpec {
    #[serde(default)]
    pub models: Vec<String>,
    #[serde(default = "default_true")]
    pub fallback_to_offline: bool,
    #[serde(default)]
    pub temperature: Option<f64>,
    #[serde(default)]
    pub max_output_tokens: Option<u32>,
}

impl Default for TaskRouteSpec {
    fn default() -> Self {
        Self {
            models: Vec::new(),
            fallback_to_offline: true,
            temperature: None,
            max_output_tokens: None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ModelRoutingConfig {
    #[serde(default)]
    pub providers: Vec<ProviderSpec>,
    #[serde(default)]
    pub models: Vec<ModelSpec>,
    #[serde(default)]
    pub routes: BTreeMap<String, TaskRouteSpec>,
}

impl ModelRoutingConfig {
    pub fn is_empty(&self) -> bool {
        self.providers.is_empty() && self.models.is_empty() && self.routes.is_empty()
    }

    pub fn route_for(&self, task: &ModelTaskRole) -> Option<&TaskRouteSpec> {
        self.routes.get(task.as_key()).or_else(|| {
            if matches!(task, ModelTaskRole::IntrospectionReviewer) {
                self.routes.get(ModelTaskRole::ExecutivePlanner.as_key())
            } else {
                None
            }
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlPlaneConfig {
    pub enabled: bool,
    pub bind_addr: std::net::SocketAddr,
    pub auth_token_env: String,
    pub allow_unauthenticated_local_control: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QoSConfig {
    pub max_concurrent_requests: usize,
    pub realtime_reserved_slots: usize,
    pub preempt_wait_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QoSClass {
    Realtime,
    Background,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SystemOneProvider {
    TypesafeJev,
    FallbackFast,
    Mock,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemOneConfig {
    #[serde(default = "default_s1_provider")]
    pub provider: SystemOneProvider,
    #[serde(default)]
    pub endpoint: String,
    #[serde(default)]
    pub api_key_env: String,
    #[serde(default)]
    pub model: String,
    pub confidence_low: f64,
    pub confidence_high: f64,
}

fn default_s1_provider() -> SystemOneProvider {
    SystemOneProvider::FallbackFast
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemTwoConfig {
    pub tiers: GeneratorTiers,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeneratorTiers {
    pub deliberative: GeneratorConfig,
    pub expressive: GeneratorConfig,
    pub fast_utility: GeneratorConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeneratorConfig {
    pub endpoint: String,
    pub api_key_env: String,
    pub model: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EmbeddingProvider {
    OpenaiCompat,
    Mock,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmbeddingConfig {
    pub provider: EmbeddingProvider,
    pub endpoint: String,
    pub api_key_env: String,
    pub model: String,
    pub dimension: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersonaManifest {
    pub persona_id: String,
    pub display_name: String,
    pub identity_summary: String,
    pub core_values: Vec<String>,
    pub speaking_style: String,
    pub dialogue_examples: Vec<DialogueExample>,
    pub dynamics_prior: DynamicsPrior,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DialogueExample {
    pub context: String,
    pub reply: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DynamicsPrior {
    /// Absent for pre-v0.7 personas. One explicit switch keeps both policies replayable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub motivation: Option<MotivationConfig>,
    pub eps_min: f64,
    pub eps_max: f64,
    pub gamma_0: f64,
    pub alpha_cbf: f64,
    pub dmn_idle_threshold_ms: u64,
    /// Only arenas whose capability clearance is `PrincipalPrivate` may become
    /// idle DMN sources. Due reminders are routed independently.
    #[serde(default = "enabled")]
    pub dmn_private_only: bool,
    pub metabolic_token_cost_scale: f64,
    pub external_metabolic_cap_per_min: f64,
    pub external_energy_floor: f64,
    pub stress_sensitivity: f64,
    pub setpoints: RootDrives,
    pub recovery_rates: RootDrives,
}

fn enabled() -> bool {
    true
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SeedLoreFile {
    #[serde(default)]
    pub seed_entities: Vec<SeedEntity>,
    #[serde(default)]
    pub seed_episodes: Vec<SeedEpisode>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SeedEntity {
    pub seed_id: String,
    pub canonical_name: String,
    pub aliases: Vec<String>,
    pub hard_anchors: BTreeMap<String, String>,
    pub trust: f64,
    pub warmth: f64,
    pub baseline_style: String,
    pub public_impression: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SeedEpisode {
    pub seed_id: String,
    pub content: String,
    pub linked_seed_entities: Vec<String>,
    pub confidentiality: ConfidentialityScope,
    pub salience: f64,
    /// Explicit disclosure tier. When omitted, `Public` seeds are shareable and
    /// all other seeds are sealed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disclosure: Option<Disclosure>,
}

/// Where a remembered episode may later be mentioned (MC-1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Disclosure {
    /// May be mentioned anywhere.
    Shareable,
    /// May be mentioned at the agent's discretion in trusted non-public arenas.
    #[default]
    Discretionary,
    /// Only in the original scope; elsewhere only its existence is released.
    Sealed,
}

impl Disclosure {
    pub const ALL: [Self; 3] = [Self::Shareable, Self::Discretionary, Self::Sealed];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Shareable => "shareable",
            Self::Discretionary => "discretionary",
            Self::Sealed => "sealed",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|tier| tier.as_str() == value)
    }
}

/// Who decided an episode's disclosure tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DisclosureSource {
    Judge,
    #[default]
    Default,
    Principal,
    Seed,
}

impl DisclosureSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Judge => "judge",
            Self::Default => "default",
            Self::Principal => "principal",
            Self::Seed => "seed",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        [Self::Judge, Self::Default, Self::Principal, Self::Seed]
            .into_iter()
            .find(|source| source.as_str() == value)
    }
}

/// How a recalled episode reached the viewer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecallRelease {
    /// The label already flows to the viewer's clearance.
    #[default]
    Native,
    /// A shareable body released across scopes.
    Shareable,
    /// A discretionary body released into a trusted non-public scope.
    Discretionary,
    /// Only the existence of a sealed record; the content stays empty.
    Pointer,
}

impl RecallRelease {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Shareable => "shareable",
            Self::Discretionary => "discretionary",
            Self::Pointer => "pointer",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        [
            Self::Native,
            Self::Shareable,
            Self::Discretionary,
            Self::Pointer,
        ]
        .into_iter()
        .find(|release| release.as_str() == value)
    }
}

/// `Strict` is the plain lattice view. `Disclosure` adds the MC-1 release rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecallMode {
    #[default]
    Strict,
    Disclosure,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolDescriptor {
    pub tool_id: String,
    pub description: String,
    pub parameters_schema: Value,
    pub min_integrity: IntegrityLevel,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolOutput {
    pub content: Value,
    pub label: SecurityLabel,
}

pub struct JudgeInput<'a> {
    /// Optional observation about the last, unambiguous delivered turn.
    pub assess_reception: bool,
    pub persona: &'a PersonaManifest,
    pub frozen_turns: &'a [TurnEntry],
    pub percepts: &'a [StampedPercept],
    pub actions: &'a [ActionDescriptor],
}

impl JudgeInput<'_> {
    pub fn media_refs(&self) -> impl Iterator<Item = MediaRef> + '_ {
        self.frozen_turns
            .iter()
            .flat_map(|turn| &turn.attachments)
            .chain(self.percepts.iter().flat_map(|frame| &frame.attachments))
            .cloned()
    }
}

/// A tentative reading of an explicit statement about continuing an exchange.
/// It carries neither authority nor evidence that a goal was satisfied.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reception {
    Welcome,
    Decline,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JudgeVerdict {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reception: Option<Reception>,
    #[serde(default)]
    pub affect_impulse: u8,
    pub salience: f64,
    pub gear: Gear,
    pub gear_confidence: f64,
    pub needs_deep_recall: bool,
    pub preferred_action_id: Option<ActionId>,
    pub action_confidence: f64,
}

pub struct RecallQuery<'a> {
    pub attachments: &'a [MediaRef],
    pub arena_key: &'a ArenaKey,
    pub clearance: &'a ConfidentialityScope,
    pub text: &'a str,
    pub limit: usize,
    pub now: UnixMs,
    /// Integrity of the viewer's effective label. Used only in `Disclosure` mode.
    pub viewer_integrity: IntegrityLevel,
    pub mode: RecallMode,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecalledEpisode {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<MediaRef>,
    pub episode_id: Uuid,
    pub content: String,
    pub label: SecurityLabel,
    pub score: f64,
    pub ppr_score: f64,
    pub created_unix_ms: UnixMs,
    pub valid_from_unix_ms: UnixMs,
    pub source_type: String,
    pub access_count: u64,
    pub entity_ids: Vec<EntityId>,
    /// Source arena, or `None` for seed lore.
    #[serde(default)]
    pub arena_key: Option<ArenaKey>,
    #[serde(default)]
    pub disclosure: Disclosure,
    #[serde(default)]
    pub disclosure_source: DisclosureSource,
    #[serde(default)]
    pub release: RecallRelease,
    /// The original confidentiality of a released or pointer entry.
    #[serde(default)]
    pub released_from: Option<ConfidentialityScope>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActivatedEntity {
    pub entity_id: EntityId,
    pub canonical_name: String,
    pub ppr_score: f64,
}

#[derive(Debug, Clone, Default)]
pub struct RecallBundle {
    pub episodes: Vec<RecalledEpisode>,
    pub activated_entities: Vec<ActivatedEntity>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn model(value: Value) -> Result<ModelSpec, serde_json::Error> {
        serde_json::from_value(value)
    }

    #[test]
    fn legacy_documents_load_and_infer_the_effective_kind() -> Result<(), serde_json::Error> {
        let chat =
            model(json!({"id":"a","provider":"p","remote_name":"r","capabilities":["text"]}))?;
        assert_eq!(chat.kind, None);
        assert_eq!(chat.metadata, None);
        assert_eq!(
            chat.effective_kind(ProviderProtocol::OpenAiCompat),
            ModelKind::Chat
        );
        let empty = model(json!({"id":"a","provider":"p","remote_name":"r"}))?;
        assert_eq!(
            empty.effective_kind(ProviderProtocol::Anthropic),
            ModelKind::Chat
        );
        let embed = model(
            json!({"id":"a","provider":"p","remote_name":"r","capabilities":["embedding"],"dimension":4}),
        )?;
        assert_eq!(
            embed.effective_kind(ProviderProtocol::OpenAiCompat),
            ModelKind::Embedding
        );
        let both = model(
            json!({"id":"a","provider":"p","remote_name":"r","capabilities":["embedding","text"]}),
        )?;
        assert_eq!(
            both.effective_kind(ProviderProtocol::OpenAiCompat),
            ModelKind::Chat
        );
        let jev = model(
            json!({"id":"a","provider":"p","remote_name":"r","capabilities":["system_one"]}),
        )?;
        assert_eq!(
            jev.effective_kind(ProviderProtocol::TypesafeJev),
            ModelKind::Judge
        );
        assert_eq!(
            jev.effective_kind(ProviderProtocol::OpenAiCompat),
            ModelKind::Chat
        );
        let explicit = model(
            json!({"id":"a","provider":"p","remote_name":"r","kind":"judge","capabilities":["text"]}),
        )?;
        assert_eq!(
            explicit.effective_kind(ProviderProtocol::OpenAiCompat),
            ModelKind::Judge
        );
        Ok(())
    }

    #[test]
    fn new_fields_round_trip_and_provider_documents_stay_compatible(
    ) -> Result<(), serde_json::Error> {
        let spec = model(json!({
            "id":"a","provider":"p","remote_name":"r","kind":"embedding","display_name":"Name",
            "dimension":8,"request_dimension":true,
            "metadata":{"max_dimension":8,"supported_dimensions":[8,4],"source":"registry","fetched_at_unix_ms":1}
        }))?;
        assert_eq!(spec.request_dimension, Some(true));
        let meta = spec.metadata.clone().unwrap_or_default();
        assert_eq!(meta.source, Some(MetadataSource::Registry));
        assert_eq!(meta.supported_dimensions, vec![8, 4]);
        assert_eq!(model(serde_json::to_value(&spec)?)?, spec);
        let provider: ProviderSpec =
            serde_json::from_value(json!({"id":"p","display_name":"Shown"}))?;
        assert_eq!(provider.display_name.as_deref(), Some("Shown"));
        Ok(())
    }

    #[test]
    fn mc1_fields_default_for_legacy_documents_and_omit_false_internal(
    ) -> Result<(), serde_json::Error> {
        let label = json!({"integrity":"TrustedPeer","confidentiality":"Public"});
        let legacy: RecalledEpisode = serde_json::from_value(json!({
            "episode_id":"00000000-0000-0000-0000-000000000001","content":"old","label":label,
            "score":1.0,"ppr_score":0.0,"created_unix_ms":1,"valid_from_unix_ms":1,
            "source_type":"verified_turn","access_count":1,"entity_ids":[]
        }))?;
        assert_eq!(legacy.arena_key, None);
        assert_eq!(legacy.disclosure, Disclosure::Discretionary);
        assert_eq!(legacy.disclosure_source, DisclosureSource::Default);
        assert_eq!(legacy.release, RecallRelease::Native);
        assert_eq!(legacy.released_from, None);
        let turn = json!({"arena_seq":1,"role":"Summary","content":"c","label":label,"unix_ts":1});
        let mut parsed: TurnEntry = serde_json::from_value(turn.clone())?;
        assert!(!parsed.internal);
        assert_eq!(serde_json::to_value(&parsed)?, turn);
        parsed.internal = true;
        assert_eq!(serde_json::to_value(&parsed)?["internal"], true);
        let seed: SeedEpisode = serde_json::from_value(json!({"seed_id":"s","content":"c",
            "linked_seed_entities":[],"confidentiality":"Public","salience":0.5}))?;
        assert_eq!(seed.disclosure, None);
        let drives = json!({"energy":0.5,"certainty":0.5,"competence":0.5,"affiliation":0.5});
        let mut prior = json!({"eps_min":0.02,"eps_max":0.98,"gamma_0":0.35,"alpha_cbf":0.05,
            "dmn_idle_threshold_ms":1,"metabolic_token_cost_scale":0.0,"external_metabolic_cap_per_min":0.0,
            "external_energy_floor":0.3,"stress_sensitivity":0.4,"setpoints":drives,"recovery_rates":drives});
        assert!(serde_json::from_value::<DynamicsPrior>(prior.clone())?.dmn_private_only);
        prior["dmn_private_only"] = json!(false);
        assert!(!serde_json::from_value::<DynamicsPrior>(prior)?.dmn_private_only);
        for tier in Disclosure::ALL {
            assert_eq!(Disclosure::parse(tier.as_str()), Some(tier));
            assert_eq!(serde_json::to_value(tier)?, json!(tier.as_str()));
        }
        assert_eq!(
            serde_json::to_value(RecallRelease::Pointer)?,
            json!("pointer")
        );
        Ok(())
    }

    #[test]
    fn kinds_and_roles_expose_single_source_tables() {
        assert_eq!(
            ModelKind::Embedding.protocols(),
            [
                ProviderProtocol::OpenAiCompat,
                ProviderProtocol::Gemini,
                ProviderProtocol::Mock
            ]
        );
        assert!(!ModelKind::Chat
            .protocols()
            .contains(&ProviderProtocol::TypesafeJev));
        assert!(ModelKind::Judge
            .protocols()
            .contains(&ProviderProtocol::TypesafeJev));
        assert_eq!(
            ModelTaskRole::AttentionJudge.accepted_kinds(),
            Some(&[ModelKind::Judge, ModelKind::Chat][..])
        );
        assert_eq!(
            ModelTaskRole::MemoryEmbedder.accepted_kinds(),
            Some(&[ModelKind::Embedding][..])
        );
        assert_eq!(
            ModelTaskRole::LanguageSpeaker.accepted_kinds(),
            Some(&[ModelKind::Chat][..])
        );
        assert_eq!(
            ModelTaskRole::from_key("custom_role").accepted_kinds(),
            None
        );
        let keys: Vec<_> = ModelTaskRole::builtin()
            .iter()
            .map(|r| r.as_key().to_owned())
            .collect();
        assert_eq!(keys[0], "attention_judge");
        assert_eq!(keys[7], "introspection_reviewer");
    }
}

/// E, C, K, A order for arrays. Time constants are seconds, not per-tick rates.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct MotivationConfig {
    pub drift_offsets: [f64; 4],
    pub half_life_seconds: [f64; 4],
    /// Fraction of integrated work assigned to the slow energy response.
    /// Zero keeps the original single-exponential projection and accounting.
    pub slow_fatigue_weight: f64,
    pub slow_half_life_seconds: f64,
    /// Ask the existing judge for explicit willingness to continue when attributable.
    pub assess_reception: bool,
    pub activity_cost: f64,
    pub weights: [u16; 4],
    pub utc_offset_minutes: Option<i32>,
    pub peak_hour: f64,
    pub rhythm_amplitude: f64,
}
impl Default for MotivationConfig {
    fn default() -> Self {
        Self {
            drift_offsets: [0., -0.05, 0., -0.10],
            half_life_seconds: [std::f64::consts::LN_2 / 0.015, 7200., 3600., 14400.],
            slow_fatigue_weight: 0.0,
            slow_half_life_seconds: 1800.0,
            assess_reception: false,
            activity_cost: 0.001,
            weights: [1, 2, 4, 4],
            utc_offset_minutes: None,
            peak_hour: 15.,
            rhythm_amplitude: 0.3,
        }
    }
}
impl MotivationConfig {
    pub fn valid(&self) -> bool {
        self.drift_offsets.iter().all(|v| (-1.0..=1.0).contains(v))
            && self
                .half_life_seconds
                .iter()
                .all(|v| v.is_finite() && *v > 0.)
            && (0.0..=1.0).contains(&self.slow_fatigue_weight)
            && self.slow_half_life_seconds.is_finite()
            && self.slow_half_life_seconds > 0.0
            && (self.slow_fatigue_weight == 0.0
                || (self.slow_half_life_seconds > self.half_life_seconds[0]
                    && (std::f64::consts::LN_2 / self.half_life_seconds[0]).is_finite()
                    && self.half_life_seconds[0] / self.slow_half_life_seconds > 0.0))
            && (0.0..=1.0).contains(&self.activity_cost)
            && (0.0..24.0).contains(&self.peak_hour)
            && (0.0..=1.0).contains(&self.rhythm_amplitude)
            && self
                .utc_offset_minutes
                .map_or(true, |v| (-720..=840).contains(&v))
    }
    pub fn phase(&self, wall: UnixMs, host_offset: i32) -> f64 {
        let minutes =
            wall.0.div_euclid(60_000) + i64::from(self.utc_offset_minutes.unwrap_or(host_offset));
        let hour = minutes.rem_euclid(1440) as f64 / 60.;
        ((hour - self.peak_hour) * std::f64::consts::TAU / 24.).cos()
    }
}

#[derive(Debug, Default, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GoalStatus {
    #[default]
    Active,
    Waiting,
    Blocked,
    Completed,
    Revoked,
    Expired,
}
impl GoalStatus {
    pub fn terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Revoked | Self::Expired)
    }
}
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct GoalProgress {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub purpose: Option<crate::agency::Purpose>,
    pub id: Uuid,
    pub arena: Option<ArenaKey>,
    pub status: GoalStatus,
    pub created: Option<UnixMs>,
    pub last_progress: Option<UnixMs>,
    pub evidence: Option<Uuid>,
    pub revision: u64,
    pub considered: u64,
    pub due_seen: bool,
    pub completion: Option<Uuid>,
    pub seen: Vec<Uuid>,
    pub retry_after: Option<UnixMs>,
    pub expires: Option<UnixMs>,
    pub estimates: Vec<ExpectationStats>,
    // One independent attempt per endpoint. Keep the evidence ID for withdrawal.
    pub credits: Vec<(Uuid, Uuid)>,
    pub previous: Option<(Uuid, GoalStatus, Option<UnixMs>)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExpectationStats {
    pub action: ActionId,
    pub arena: ArenaKey,
    pub observations: Vec<(Uuid, bool)>,
}
impl ExpectationStats {
    pub fn probability(&self) -> f64 {
        (1. + self.observations.iter().filter(|(_, yes)| *yes).count() as f64)
            / (2. + self.observations.len() as f64)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventValue {
    pub evidence: Uuid,
    pub goal_id: Option<Uuid>,
    pub components: [f64; 4],
    pub valence: f64,
}

/// Host-verified observation. A delivery receipt by itself never issues this proof.
#[derive(Debug, Clone)]
pub struct GoalEvidence {
    pub goal: Uuid,
    pub revision: u64,
    pub id: Uuid,
    /// Absent when the condition was met independently of any agent action.
    pub task_id: Option<Uuid>,
    pub arena: ArenaKey,
    pub label: SecurityLabel,
    pub at: UnixMs,
    pub result: GoalChange,
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GoalChange {
    Progress,
    Fulfilled,
    Setback,
    Wait(UnixMs),
    Blocked,
    Resume,
    Revoke,
    Retract(Uuid),
}
impl TemporalGoal {
    pub fn visible_in(&self, arena: &ArenaKey, label: &SecurityLabel) -> bool {
        self.progress.arena.as_ref().map_or(true, |a| a == arena)
            && (self.progress.purpose.is_none() || self.origin_label == *label)
            && self.origin_label.can_flow_to(&label.confidentiality)
            && self.origin_label.integrity >= label.integrity
            && !self.progress.status.terminal()
    }
    pub fn initialize(&mut self, now: UnixMs) {
        let p = &mut self.progress;
        if p.id.is_nil() {
            p.id = Uuid::now_v7();
        }
        // Older snapshots counted progress as success and have no task provenance.
        // Preserve status, but never promote their event counts to attempt counts.
        if p.credits.is_empty() {
            p.estimates.clear();
        }
        p.created.get_or_insert(now);
        p.revision = p.revision.max(1);
    }
    pub fn refresh(&mut self, now: UnixMs) -> bool {
        let p = &mut self.progress;
        if p.status.terminal() {
            return false;
        }
        if p.expires.is_some_and(|end| end <= now) {
            p.status = GoalStatus::Expired;
            p.previous = None;
        } else if p.status == GoalStatus::Waiting && p.retry_after.is_some_and(|at| at <= now) {
            p.status = GoalStatus::Active;
            p.retry_after = None;
            p.previous = None;
        } else if self.due_unix_ms.is_some_and(|due| due <= now) && !p.due_seen {
            p.due_seen = true;
        } else {
            return false;
        }
        p.revision = p.revision.saturating_add(1);
        true
    }
    /// CAS and scope checks precede any effects, including learning and affect.
    pub fn apply(
        &mut self,
        e: &GoalEvidence,
        history: &crate::feedback::InteractionHistory,
        agency: &mut crate::agency::Agency,
    ) -> bool {
        use GoalChange::*;
        let p = &mut self.progress;
        if e.id.is_nil()
            || p.id.is_nil()
            || p.id != e.goal
            || p.revision != e.revision
            || p.revision == u64::MAX
            || p.arena.as_ref() != Some(&e.arena)
            || self.origin_label != e.label
            || p.last_progress.or(p.created).is_some_and(|at| at > e.at)
            || p.seen.contains(&e.id)
            || ((p.status.terminal() || p.expires.is_some_and(|end| end <= e.at))
                && !matches!(e.result, Retract(_)))
            || matches!(e.result, Wait(until) if until <= e.at)
            || (e.task_id.is_some() && !matches!(e.result, Fulfilled | Setback))
        {
            return false;
        }

        let concern = p
            .purpose
            .as_ref()
            .and_then(|purpose| agency.results_for(purpose, e));
        if let Retract(id) = e.result {
            let restore = p
                .previous
                .filter(|prior| prior.0 == id && p.evidence == Some(id));
            let credited = p.credits.iter().any(|(_, proof)| *proof == id);
            // A setback may have no task credit and may no longer be the
            // latest state change. A still-retained outcome is its own proof.
            let retained = concern.as_ref().is_some_and(|c| {
                c.results
                    .iter()
                    .any(|sample| sample.goal == e.goal && sample.id == id)
            });
            if !credited && !retained && restore.is_none() && p.completion != Some(id) {
                return false;
            }
            for stat in &mut p.estimates {
                stat.observations.retain(|v| v.0 != id);
            }
            p.credits.retain(|(_, proof)| *proof != id);
            if let Some((_, status, retry)) = restore {
                p.status = status;
                p.retry_after = retry;
                p.previous = None;
            } else if p.completion == Some(id) {
                p.status = GoalStatus::Active;
            }
            if p.completion == Some(id) {
                p.completion = None;
            }
            if p.expires.is_some_and(|end| end <= e.at) && !p.status.terminal() {
                p.status = GoalStatus::Expired;
                p.retry_after = None;
            }
        } else {
            if let Some(task_id) = e.task_id {
                let Some(a) = history.get(task_id) else {
                    return false;
                };
                if !a.complete
                    || a.arena != e.arena
                    || a.label != e.label
                    || a.observed_at > e.at
                    || a.issued_at > a.observed_at
                    || p.created.is_some_and(|at| at > a.issued_at)
                    || p.credits.iter().any(|(task, _)| *task == task_id)
                {
                    return false;
                }
                p.credits.push((task_id, e.id));
                p.credits.drain(..p.credits.len().saturating_sub(512));
                if !p
                    .estimates
                    .iter()
                    .any(|s| s.action == a.action && s.arena == e.arena)
                {
                    if p.estimates.len() >= 16 {
                        p.estimates.remove(0);
                    }
                    p.estimates.push(ExpectationStats {
                        action: a.action.clone(),
                        arena: e.arena.clone(),
                        observations: vec![],
                    });
                }
                if let Some(stat) = p
                    .estimates
                    .iter_mut()
                    .find(|s| s.action == a.action && s.arena == e.arena)
                {
                    stat.observations
                        .push((e.id, matches!(e.result, Fulfilled)));
                    stat.observations
                        .drain(..stat.observations.len().saturating_sub(32));
                }
            }
            p.previous = Some((e.id, p.status, p.retry_after));
            p.retry_after = None;
            p.status = match e.result {
                Fulfilled => {
                    p.completion = Some(e.id);
                    GoalStatus::Completed
                }
                Wait(at) => {
                    p.retry_after = Some(at);
                    GoalStatus::Waiting
                }
                Blocked | Setback => GoalStatus::Blocked,
                Revoke => GoalStatus::Revoked,
                _ => GoalStatus::Active,
            };
        }
        if let Some(c) = concern {
            crate::agency::Concern::outcome(c, e);
        }
        p.seen.push(e.id);
        p.seen.drain(..p.seen.len().saturating_sub(512));
        p.evidence = Some(e.id);
        p.last_progress = Some(e.at);
        p.revision = p.revision.saturating_add(1);
        true
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivityPhase {
    Running,
    Blocked,
    Yielding,
}
#[derive(Debug, Clone, Serialize)]
pub struct ActivityState {
    pub modulators: Option<CognitiveModulators>,
    pub revision: u64,
    pub committed: u64,
    pub phase: ActivityPhase,
    pub instruction: String,
    pub pending: bool,
    pub trigger_seq: u64,
}
#[derive(Debug, Clone)]
pub struct Revision {
    pub task: Uuid,
    pub cap: ArenaCap,
    pub label: SecurityLabel,
    pub expected: u64,
    pub trigger_seq: u64,
    pub instruction: String,
    pub yield_at_boundary: bool,
}
impl ActivityState {
    pub fn propose(&mut self, rev: &Revision) -> bool {
        if self.revision != rev.expected
            || self.pending
            || self.trigger_seq >= rev.trigger_seq
            || self.phase == ActivityPhase::Yielding
        {
            return false;
        }
        self.pending = true;
        true
    }
    pub fn advance(
        &mut self,
        version: u64,
        committed: u64,
        blocked: bool,
        revision: Option<&Revision>,
    ) -> bool {
        if version != self.revision
            || committed < self.committed
            || self.phase == ActivityPhase::Yielding
        {
            return false;
        }
        if let Some(rev) = revision {
            if !self.pending || rev.expected != version || self.revision == u64::MAX {
                return false;
            }
            self.revision += 1;
            self.trigger_seq = rev.trigger_seq;
            self.instruction.clone_from(&rev.instruction);
            self.pending = false;
            self.phase = if rev.yield_at_boundary {
                ActivityPhase::Yielding
            } else {
                ActivityPhase::Running
            };
        } else {
            self.phase = if blocked {
                ActivityPhase::Blocked
            } else {
                ActivityPhase::Running
            };
        }
        self.committed = committed;
        true
    }
}
