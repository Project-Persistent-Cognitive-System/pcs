//! Lock-free, hot-reloadable multi-protocol router for brain-region tasks.

use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, PoisonError,
    },
    time::Instant,
};

use arc_swap::{ArcSwap, ArcSwapOption};
use pcs_core::{
    bus::{TelemetryBroadcast, TelemetryEvent},
    error::PcsError,
    future::BoxFuture,
    ports::{
        EmbeddingPort, GenerationOutput, GeneratorInput, GeneratorPort, JudgePort, SegmentSource,
        SegmentStream,
    },
    schema::{
        JudgeInput, JudgeVerdict, ModelCapability, ModelKind, ModelSpec, ModelTaskRole,
        ProviderProtocol, QoSClass, RuntimeConfig, RuntimeSnapshot, TaskRouteSpec,
    },
    state::StateReader,
};
use reqwest::Client;
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use crate::{
    presets::{resolve_provider, ResolvedProvider},
    protocols::{
        accepts_media, embed_with_provider, generate_with_provider, inference,
        jev::{evaluate_jev, evaluate_via_generator},
        stream_with_provider, GenerationOptions, Operation, ProtocolTransport, UsageReporter,
    },
    qos_limiter::TieredQoSLimiter,
};

#[derive(Clone)]
pub struct CompiledCandidate {
    pub provider: ResolvedProvider,
    pub model: ModelSpec,
}

#[derive(Clone)]
pub struct CompiledRoute {
    pub spec: TaskRouteSpec,
    pub candidates: Vec<CompiledCandidate>,
}

#[derive(Clone)]
pub struct CompiledRoutingTable {
    pub routes: BTreeMap<String, CompiledRoute>,
    pub embedding_dimension: usize,
    pub confidence_low: f64,
}

impl CompiledRoutingTable {
    pub fn route_for(&self, task: &ModelTaskRole) -> Option<&CompiledRoute> {
        self.routes.get(task.as_key()).or_else(|| {
            if matches!(task, ModelTaskRole::IntrospectionReviewer) {
                self.routes.get(ModelTaskRole::ExecutivePlanner.as_key())
            } else {
                None
            }
        })
    }
}

const MAX_DISPLAY_NAME_CHARS: usize = 200;
const MAX_MODALITIES: usize = 16;
const MAX_MODALITY_CHARS: usize = 32;

fn config_err(message: String) -> PcsError {
    PcsError::Config(message)
}

/// Kind, dimension and metadata rules that depend only on the model and its provider.
fn validate_model_kind(
    model: &ModelSpec,
    protocol: ProviderProtocol,
    provider_id: &str,
) -> Result<(), PcsError> {
    let id = &model.id;
    if let Some(kind) = model.kind {
        if !kind.protocols().contains(&protocol) {
            return Err(config_err(format!(
                "model '{id}' kind '{kind}' is not supported by {} provider '{provider_id}'",
                protocol.as_key()
            )));
        }
        let caps = &model.capabilities;
        match kind {
            ModelKind::Embedding => {
                if model.dimension.unwrap_or(0) == 0 {
                    return Err(config_err(format!(
                        "embedding model '{id}' must specify a positive dimension"
                    )));
                }
                if caps.contains(&ModelCapability::Text)
                    || caps.contains(&ModelCapability::SystemOne)
                {
                    return Err(config_err(format!(
                        "embedding model '{id}' must not declare text or system_one capability"
                    )));
                }
            }
            ModelKind::Chat | ModelKind::Judge => {
                if model.dimension.is_some() {
                    return Err(config_err(format!(
                        "{kind} model '{id}' must not set dimension"
                    )));
                }
                if model.request_dimension == Some(true) {
                    return Err(config_err(format!(
                        "{kind} model '{id}' must not set request_dimension"
                    )));
                }
                if caps.contains(&ModelCapability::Embedding) {
                    return Err(config_err(format!(
                        "{kind} model '{id}' must not declare embedding capability"
                    )));
                }
            }
        }
    }
    if model.request_dimension == Some(true)
        && model.effective_kind(protocol) != ModelKind::Embedding
    {
        return Err(config_err(format!(
            "model '{id}' request_dimension requires an embedding model"
        )));
    }
    if model
        .display_name
        .as_ref()
        .is_some_and(|name| name.chars().count() > MAX_DISPLAY_NAME_CHARS)
    {
        return Err(config_err(format!(
            "model '{id}' display_name must be at most {MAX_DISPLAY_NAME_CHARS} characters"
        )));
    }
    if let Some(meta) = &model.metadata {
        if meta.context_window == Some(0)
            || meta.max_output == Some(0)
            || meta.max_dimension == Some(0)
        {
            return Err(config_err(format!(
                "model '{id}' metadata numeric fields must be positive"
            )));
        }
        if meta.supported_dimensions.contains(&0) {
            return Err(config_err(format!(
                "model '{id}' metadata supported_dimensions must be positive"
            )));
        }
        for list in [&meta.input_modalities, &meta.output_modalities] {
            if list.len() > MAX_MODALITIES
                || list
                    .iter()
                    .any(|item| item.is_empty() || item.chars().count() > MAX_MODALITY_CHARS)
            {
                return Err(config_err(format!(
                    "model '{id}' metadata modalities allow at most {MAX_MODALITIES} items of {MAX_MODALITY_CHARS} characters"
                )));
            }
        }
    }
    Ok(())
}

pub fn compile_routing_config(config: &RuntimeConfig) -> Result<CompiledRoutingTable, PcsError> {
    let routing = config.effective_model_routing();
    let mut providers = BTreeMap::new();
    for spec in &routing.providers {
        let resolved = resolve_provider(spec)?;
        if providers.insert(resolved.id.clone(), resolved).is_some() {
            return Err(PcsError::Config(format!(
                "duplicate provider id '{}'",
                spec.id
            )));
        }
    }

    let mut models = BTreeMap::new();
    for model in &routing.models {
        if model.id.trim().is_empty() || model.remote_name.trim().is_empty() {
            return Err(PcsError::Config(
                "model id and remote_name must not be empty".into(),
            ));
        }
        let Some(provider) = providers.get(&model.provider) else {
            return Err(PcsError::Config(format!(
                "model '{}' references unknown provider '{}'",
                model.id, model.provider
            )));
        };
        if let Some(temp) = model.temperature {
            if !temp.is_finite() || temp < 0.0 {
                return Err(PcsError::Config(format!(
                    "model '{}' temperature must be finite and non-negative",
                    model.id
                )));
            }
        }
        if model.max_output_tokens == Some(0) {
            return Err(PcsError::Config(format!(
                "model '{}' max_output_tokens must be positive",
                model.id
            )));
        }
        validate_model_kind(model, provider.protocol, &provider.id)?;
        let kind = model.effective_kind(provider.protocol);
        if provider
            .preset
            .as_deref()
            .and_then(crate::presets::preset_kinds)
            .is_some_and(|kinds| !kinds.contains(&kind.as_key()))
        {
            return Err(config_err(format!(
                "model '{}' kind '{kind}' is unsupported by preset for provider '{}'",
                model.id, provider.id
            )));
        }
        if model.capabilities.contains(&ModelCapability::Embedding) {
            let unsupported_protocol = match provider.protocol {
                ProviderProtocol::Anthropic => Some("anthropic"),
                ProviderProtocol::TypesafeJev => Some("typesafe_jev"),
                _ => None,
            };
            if let Some(protocol) = unsupported_protocol {
                return Err(PcsError::Config(format!(
                    "{protocol} provider '{}' does not support embeddings for model '{}'",
                    provider.id, model.id
                )));
            }
            if model.dimension.unwrap_or(0) == 0 {
                return Err(PcsError::Config(format!(
                    "embedding model '{}' must specify a positive dimension",
                    model.id
                )));
            }
        }
        if models
            .insert(
                model.id.clone(),
                CompiledCandidate {
                    provider: provider.clone(),
                    model: model.clone(),
                },
            )
            .is_some()
        {
            return Err(PcsError::Config(format!(
                "duplicate model id '{}'",
                model.id
            )));
        }
    }

    let mut routes = BTreeMap::new();
    let mut embed_dimension: Option<usize> = None;
    for (role_key, spec) in &routing.routes {
        if role_key.trim().is_empty() {
            return Err(PcsError::Config("route key must not be empty".into()));
        }
        if !spec.fallback_to_offline && spec.models.is_empty() {
            return Err(PcsError::Config(format!(
                "route '{role_key}' has no models and fallback_to_offline = false"
            )));
        }
        if let Some(temp) = spec.temperature {
            if !temp.is_finite() || temp < 0.0 {
                return Err(PcsError::Config(format!(
                    "route '{role_key}' temperature must be finite and non-negative"
                )));
            }
        }
        if spec.max_output_tokens == Some(0) {
            return Err(PcsError::Config(format!(
                "route '{role_key}' max_output_tokens must be positive"
            )));
        }
        let mut seen = HashSet::new();
        let mut candidates = Vec::with_capacity(spec.models.len());
        for model_id in &spec.models {
            if !seen.insert(model_id.as_str()) {
                return Err(PcsError::Config(format!(
                    "route '{role_key}' contains duplicate model '{model_id}'"
                )));
            }
            let Some(candidate) = models.get(model_id) else {
                return Err(PcsError::Config(format!(
                    "route '{role_key}' references unknown model '{model_id}'"
                )));
            };
            let role = ModelTaskRole::from_key(role_key);
            let kind = candidate.model.effective_kind(candidate.provider.protocol);
            if let Some(accepted) = role.accepted_kinds() {
                // Legacy compat: an embedding-flagged model without explicit kind may still
                // serve `memory_embedder`, even when it also declares `text`.
                let legacy_embedder = role == ModelTaskRole::MemoryEmbedder
                    && candidate.model.kind.is_none()
                    && candidate
                        .model
                        .capabilities
                        .contains(&ModelCapability::Embedding);
                // Legacy compat: judge routes never rejected mock-protocol models.
                let legacy_mock_judge = candidate.provider.protocol == ProviderProtocol::Mock
                    && candidate.model.kind.is_none()
                    && accepted.contains(&ModelKind::Judge);
                if !accepted.contains(&kind) && !legacy_embedder && !legacy_mock_judge {
                    let accepts = accepted
                        .iter()
                        .map(ModelKind::as_key)
                        .collect::<Vec<_>>()
                        .join(" or ");
                    let inferred = if candidate.model.kind.is_none() {
                        " (inferred from capability flags)"
                    } else {
                        ""
                    };
                    return Err(PcsError::Config(format!(
                        "route '{role_key}' accepts {accepts}, model '{model_id}' is {kind}{inferred}"
                    )));
                }
            }
            if role == ModelTaskRole::MemoryEmbedder {
                let dim = candidate.model.dimension.ok_or_else(|| {
                    PcsError::Config(format!("embedding model '{model_id}' missing dimension"))
                })?;
                if let Some(prev) = embed_dimension {
                    if prev != dim {
                        return Err(PcsError::Config(
                            "all models in 'memory_embedder' route must share the same dimension"
                                .into(),
                        ));
                    }
                } else {
                    embed_dimension = Some(dim);
                }
            }
            candidates.push(candidate.clone());
        }
        routes.insert(
            role_key.clone(),
            CompiledRoute {
                spec: spec.clone(),
                candidates,
            },
        );
    }

    let embedding_dimension = embed_dimension
        .or_else(|| config.effective_embedding_dimension())
        .ok_or_else(|| PcsError::Config("embedding dimension must be configured".into()))?;
    if embedding_dimension == 0 {
        return Err(PcsError::Config(
            "embedding dimension must be positive".into(),
        ));
    }
    Ok(CompiledRoutingTable {
        routes,
        embedding_dimension,
        confidence_low: config.system_one.confidence_low.clamp(0.0, 1.0),
    })
}

struct VersionedTable {
    source: Option<Arc<RuntimeSnapshot>>,
    table: Arc<CompiledRoutingTable>,
}

#[derive(Clone)]
pub struct OfflineFallbacks {
    pub judge: Arc<dyn JudgePort>,
    pub generator: Arc<dyn GeneratorPort>,
    pub embedder: Arc<dyn EmbeddingPort>,
}

struct LogicalCall {
    id: uuid::Uuid,
    origin: Option<pcs_core::bus::RequestOrigin>,
    activity: Option<pcs_core::schema::MotivationConfig>,
    once: std::sync::Once,
}

struct CachedEmbedding {
    table: std::sync::Weak<CompiledRoutingTable>,
    scope: (
        pcs_core::security::ArenaKey,
        u64,
        pcs_core::security::SecurityLabel,
    ),
    input: String,
    media: Vec<pcs_core::schema::MediaRef>,
    index: usize,
    vector: Vec<f32>,
}
impl CachedEmbedding {
    fn matches(
        &self,
        table: &Arc<CompiledRoutingTable>,
        origin: &pcs_core::bus::RequestOrigin,
        index: usize,
        text: &str,
        media: &[pcs_core::schema::MediaRef],
    ) -> bool {
        self.index == index
            && self.scope.0 == origin.arena
            && self.scope.1 == origin.seq
            && self.scope.2 == origin.label
            && self.table.ptr_eq(&Arc::downgrade(table))
            && self.input == text
            && self.media == media
    }
}
pub struct ModelRouter {
    vectors: Mutex<std::collections::VecDeque<CachedEmbedding>>,
    media: Option<Arc<dyn pcs_core::ports::MediaResolver>>,
    client: Client,
    limiter: TieredQoSLimiter,
    usage: UsageReporter,
    usage_counters: Arc<UsageCounters>,
    offline: bool,
    config_reader: Option<StateReader<RuntimeSnapshot>>,
    compiled: ArcSwap<VersionedTable>,
    fallback_judge: Arc<dyn JudgePort>,
    fallback_generator: Arc<dyn GeneratorPort>,
    fallback_embedder: Arc<dyn EmbeddingPort>,
}

impl ModelRouter {
    fn transport<'a>(&'a self, usage: &'a UsageReporter) -> ProtocolTransport<'a> {
        ProtocolTransport {
            media: self.media.as_deref(),
            client: &self.client,
            limiter: &self.limiter,
            usage,
        }
    }

    fn logical(&self) -> LogicalCall {
        let activity = self
            .compiled
            .load()
            .source
            .as_ref()
            .and_then(|s| s.persona.dynamics_prior.motivation.clone());
        LogicalCall {
            id: uuid::Uuid::now_v7(),
            origin: pcs_core::bus::RequestOrigin::current(),
            activity,
            once: std::sync::Once::new(),
        }
    }
    fn trace(
        &self,
        logical: &LogicalCall,
        task: &ModelTaskRole,
        qos: QoSClass,
        candidate: Option<&CompiledCandidate>,
        fallback_index: usize,
    ) -> AttemptTrace {
        let origin = logical.origin.as_ref();
        let shared = origin.filter(|_| matches!(task, ModelTaskRole::AttentionJudge));
        let integrity = origin.map(|o| o.label.integrity);
        if let Some(cfg) = &logical.activity {
            let slot = match task {
                ModelTaskRole::AttentionJudge | ModelTaskRole::MemoryRetentionJudge => Some(0),
                ModelTaskRole::ExecutivePlanner | ModelTaskRole::SkillPlanner => Some(1),
                ModelTaskRole::LanguageSpeaker => Some(2),
                ModelTaskRole::IntrospectionReviewer | ModelTaskRole::MemoryCompactor => Some(3),
                _ => None,
            };
            if let Some(slot) = slot {
                let once = shared.map_or(&logical.once, |o| o.charged.as_ref());
                once.call_once(|| {
                    self.usage.activity(
                        integrity.unwrap_or(pcs_core::security::IntegrityLevel::UntrustedExternal),
                        cfg.weights[slot].into(),
                        cfg.activity_cost,
                    )
                });
            }
        }
        AttemptTrace {
            // The executive reserves a request before compiling its context.
            // Link the one plan (including all of its retries) to that evidence.
            // Nested work and per-task calls keep their own request identities.
            // Effort accounting above must remain independent of this join.
            logical_id: shared
                .or_else(|| {
                    origin.filter(|o| {
                        matches!(task, ModelTaskRole::ExecutivePlanner)
                            && o.wave.is_some()
                            && o.task.is_none()
                    })
                })
                .map_or(logical.id, |o| o.request),
            attempt_id: uuid::Uuid::new_v4(),
            started_at_ms: crate::billing::now_ms(),
            meter: crate::billing::Meter::new(candidate.map(|c| (&c.provider, &c.model))),
            origin: logical.origin.clone(),
            kind: candidate.map(|c| c.model.effective_kind(c.provider.protocol)),
            telemetry: self.usage.telemetry(),
            counters: self.usage_counters.clone(),
            trusted: integrity.map_or_else(
                || self.usage.trusted_origin(),
                |i| i != pcs_core::security::IntegrityLevel::UntrustedExternal,
            ),
            task: task.clone(),
            qos,
            fallback_index,
            provider: candidate.map(|entry| entry.provider.id.clone()),
            model: candidate.map(|entry| entry.model.id.clone()),
            protocol: candidate.map_or(ProviderProtocol::Mock, |entry| entry.provider.protocol),
            started: Instant::now(),
            used: Arc::new(Mutex::new(None)),
            ok: false,
        }
    }

    pub fn usage_snapshot(&self) -> UsageSnapshot {
        self.usage_counters.snapshot()
    }

    pub fn from_snapshot(
        client: Client,
        snapshot: Arc<RuntimeSnapshot>,
        config_reader: Option<StateReader<RuntimeSnapshot>>,
        limiter: TieredQoSLimiter,
        usage: UsageReporter,
        offline: bool,
        fallbacks: OfflineFallbacks,
    ) -> Result<Self, PcsError> {
        let table = Arc::new(compile_routing_config(&snapshot.config)?);
        Ok(Self {
            vectors: Default::default(),
            media: None,
            client,
            limiter,
            usage,
            usage_counters: Arc::new(UsageCounters::default()),
            offline,
            config_reader,
            compiled: ArcSwap::from_pointee(VersionedTable {
                source: Some(snapshot),
                table,
            }),
            fallback_judge: fallbacks.judge,
            fallback_generator: fallbacks.generator,
            fallback_embedder: fallbacks.embedder,
        })
    }

    pub fn from_config(
        client: Client,
        config: &RuntimeConfig,
        limiter: TieredQoSLimiter,
        usage: UsageReporter,
        offline: bool,
        fallbacks: OfflineFallbacks,
    ) -> Result<Self, PcsError> {
        let table = Arc::new(compile_routing_config(config)?);
        Ok(Self {
            vectors: Default::default(),
            media: None,
            client,
            limiter,
            usage,
            usage_counters: Arc::new(UsageCounters::default()),
            offline,
            config_reader: None,
            compiled: ArcSwap::from_pointee(VersionedTable {
                source: None,
                table,
            }),
            fallback_judge: fallbacks.judge,
            fallback_generator: fallbacks.generator,
            fallback_embedder: fallbacks.embedder,
        })
    }

    /// Lock-free refresh from `WorldState.config` whenever a validated reload lands.
    pub fn current_table(&self) -> Arc<CompiledRoutingTable> {
        let current = self.compiled.load_full();
        let Some(reader) = &self.config_reader else {
            return Arc::clone(&current.table);
        };
        let latest = reader.load();
        if current
            .source
            .as_ref()
            .is_some_and(|src| Arc::ptr_eq(src, &latest))
        {
            return Arc::clone(&current.table);
        }
        match compile_routing_config(&latest.config) {
            Ok(next) => {
                let table = Arc::new(next);
                self.compiled.store(Arc::new(VersionedTable {
                    source: Some(latest),
                    table: Arc::clone(&table),
                }));
                table
            }
            Err(error) => {
                tracing::warn!(%error, "ignoring invalid runtime model table during refresh");
                Arc::clone(&current.table)
            }
        }
    }

    pub fn with_media_resolver(mut self, store: Arc<dyn pcs_core::ports::MediaResolver>) -> Self {
        self.media = Some(store);
        self
    }

    pub fn is_offline(&self) -> bool {
        self.offline
    }

    pub fn active_embedding_space(&self) -> (String, usize, bool) {
        let table = self.current_table();
        let dim = table.embedding_dimension;
        if self.offline {
            return (format!("pcs-mock:{dim}"), dim, false);
        }
        let route = table.route_for(&ModelTaskRole::MemoryEmbedder);
        let ready = route.and_then(|r| {
            r.candidates.iter().find(|c| {
                c.provider.protocol != ProviderProtocol::Mock && c.provider.is_credential_ready()
            })
        });
        match ready {
            Some(c) => (c.model.remote_name.clone(), dim, false),
            None => {
                let configured_remote = route.is_some_and(|r| {
                    r.candidates
                        .iter()
                        .any(|c| c.provider.protocol != ProviderProtocol::Mock)
                });
                (format!("pcs-mock:{dim}"), dim, configured_remote)
            }
        }
    }
}

fn can_retry_next(error: &PcsError) -> bool {
    matches!(
        error,
        PcsError::Inference {
            retriable: true,
            ..
        }
    )
}

struct AttemptTrace {
    attempt_id: uuid::Uuid,
    started_at_ms: u64,
    meter: crate::billing::Meter,
    logical_id: uuid::Uuid,
    origin: Option<pcs_core::bus::RequestOrigin>,
    kind: Option<ModelKind>,
    telemetry: TelemetryBroadcast,
    counters: Arc<UsageCounters>,
    trusted: bool,
    task: ModelTaskRole,
    qos: QoSClass,
    fallback_index: usize,
    provider: Option<String>,
    model: Option<String>,
    protocol: ProviderProtocol,
    started: Instant,
    used: Arc<Mutex<Option<u64>>>,
    ok: bool,
}

impl AttemptTrace {
    fn complete<T>(mut self, result: Result<T, PcsError>) -> Result<T, PcsError> {
        self.ok = result.is_ok();
        result
    }

    fn stream(self, result: Result<SegmentStream, PcsError>) -> Result<SegmentStream, PcsError> {
        result.map(|stream| {
            Box::new(TracedStream {
                stream: Some(stream),
                trace: Some(self),
            }) as SegmentStream
        })
    }
}

impl Drop for AttemptTrace {
    fn drop(&mut self) {
        let usage_tokens = *self.used.lock().unwrap_or_else(PoisonError::into_inner);
        let latency_ms = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.counters.record(self, usage_tokens, latency_ms);
        self.telemetry.publish(TelemetryEvent::ModelCallTrace {
            logical_id: self.logical_id,
            attempt_id: self.attempt_id,
            started_at_ms: self.started_at_ms,
            usage_details: self.meter.finish(usage_tokens),
            trigger_seq: self.origin.as_ref().map(|o| o.seq),
            arena_key: self.origin.as_ref().map(|o| o.arena.clone()),
            task_id: self.origin.as_ref().and_then(|o| o.task),
            wave_id: self.origin.as_ref().and_then(|o| o.wave),
            model_kind: self.kind,
            task_role: self.task.as_key().to_owned(),
            provider_id: self.provider.take(),
            model_id: self.model.take(),
            protocol: self.protocol,
            qos: self.qos,
            fallback_index: self.fallback_index,
            latency_ms,
            usage_tokens,
            ok: self.ok,
        });
    }
}

#[derive(Debug, Default, Serialize)]
pub struct UsageSnapshot {
    pub reported_calls: u64,
    pub by_kind: BTreeMap<String, RoleUsage>,
    pub total_calls: u64,
    pub failed_calls: u64,
    pub total_tokens: u64,
    pub trusted_tokens: u64,
    pub external_tokens: u64,
    pub by_role: BTreeMap<String, RoleUsage>,
    pub by_model: BTreeMap<String, ModelUsage>,
}

#[derive(Debug, Serialize)]
pub struct RoleUsage {
    pub reported_calls: u64,
    pub calls: u64,
    pub failed_calls: u64,
    pub tokens: u64,
    pub total_latency_ms: u64,
}

#[derive(Debug, Serialize)]
pub struct ModelUsage {
    pub provider_id: String,
    pub calls: u64,
    pub failed_calls: u64,
    pub tokens: u64,
    pub last_latency_ms: u64,
}

#[derive(Default)]
struct AttemptCounts {
    reported: AtomicU64,
    calls: AtomicU64,
    failures: AtomicU64,
    tokens: AtomicU64,
}

impl AttemptCounts {
    fn record(&self, ok: bool, tokens: Option<u64>) {
        if tokens.is_some() {
            self.reported.fetch_add(1, Ordering::Relaxed);
        }
        self.calls.fetch_add(1, Ordering::Relaxed);
        if !ok {
            self.failures.fetch_add(1, Ordering::Relaxed);
        }
        self.tokens
            .fetch_add(tokens.unwrap_or_default(), Ordering::Relaxed);
    }
}

#[derive(Default)]
struct RoleCounters {
    attempts: AttemptCounts,
    total_latency_ms: AtomicU64,
}

#[derive(Default)]
struct ModelCounters {
    attempts: AttemptCounts,
    provider: ArcSwapOption<String>,
    last_latency_ms: AtomicU64,
}

#[derive(Default)]
struct UsageCounters {
    kinds: ArcSwap<BTreeMap<String, Arc<RoleCounters>>>,
    attempts: AttemptCounts,
    trusted_tokens: AtomicU64,
    external_tokens: AtomicU64,
    roles: ArcSwap<BTreeMap<String, Arc<RoleCounters>>>,
    models: ArcSwap<BTreeMap<String, Arc<ModelCounters>>>,
}

// Completed attempts never hold a lock across I/O. Registration is the only
// operation that copies the map, and happens once per observed key.
fn counters_for<T: Default>(directory: &ArcSwap<BTreeMap<String, Arc<T>>>, key: &str) -> Arc<T> {
    if let Some(entry) = directory.load().get(key) {
        return entry.clone();
    }
    let entry = Arc::new(T::default());
    directory.rcu(|current| {
        if current.contains_key(key) {
            return current.clone();
        }
        let mut next = (**current).clone();
        next.insert(key.to_owned(), entry.clone());
        Arc::new(next)
    });
    directory.load().get(key).cloned().unwrap_or(entry)
}

impl UsageCounters {
    fn record(&self, trace: &AttemptTrace, tokens: Option<u64>, latency_ms: u64) {
        let kind = if trace.protocol == ProviderProtocol::Mock {
            "offline"
        } else {
            match trace.kind {
                Some(ModelKind::Chat) => "llm",
                Some(ModelKind::Judge) => "jev",
                Some(ModelKind::Embedding) => "embedding",
                None => "unknown",
            }
        };
        let group = counters_for(&self.kinds, kind);
        group.attempts.record(trace.ok, tokens);
        group
            .total_latency_ms
            .fetch_add(latency_ms, Ordering::Relaxed);
        self.attempts.record(trace.ok, tokens);
        let origin = if trace.trusted {
            &self.trusted_tokens
        } else {
            &self.external_tokens
        };
        origin.fetch_add(tokens.unwrap_or_default(), Ordering::Relaxed);
        let role = counters_for(&self.roles, trace.task.as_key());
        role.attempts.record(trace.ok, tokens);
        role.total_latency_ms
            .fetch_add(latency_ms, Ordering::Relaxed);
        if let Some(id) = trace.model.as_deref() {
            let model = counters_for(&self.models, id);
            model.attempts.record(trace.ok, tokens);
            let current = model.provider.load();
            if current.as_deref() != trace.provider.as_ref() {
                model.provider.store(trace.provider.clone().map(Arc::new));
            }
            model.last_latency_ms.store(latency_ms, Ordering::Relaxed);
        }
    }

    fn snapshot(&self) -> UsageSnapshot {
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        UsageSnapshot {
            reported_calls: read(&self.attempts.reported),
            by_kind: self
                .kinds
                .load()
                .iter()
                .map(|(key, g)| {
                    (
                        key.clone(),
                        RoleUsage {
                            reported_calls: read(&g.attempts.reported),
                            calls: read(&g.attempts.calls),
                            failed_calls: read(&g.attempts.failures),
                            tokens: read(&g.attempts.tokens),
                            total_latency_ms: read(&g.total_latency_ms),
                        },
                    )
                })
                .collect(),
            total_calls: read(&self.attempts.calls),
            failed_calls: read(&self.attempts.failures),
            total_tokens: read(&self.attempts.tokens),
            trusted_tokens: read(&self.trusted_tokens),
            external_tokens: read(&self.external_tokens),
            by_role: self
                .roles
                .load()
                .iter()
                .map(|(key, role)| {
                    (
                        key.clone(),
                        RoleUsage {
                            reported_calls: read(&role.attempts.reported),
                            calls: read(&role.attempts.calls),
                            failed_calls: read(&role.attempts.failures),
                            tokens: read(&role.attempts.tokens),
                            total_latency_ms: read(&role.total_latency_ms),
                        },
                    )
                })
                .collect(),
            by_model: self
                .models
                .load()
                .iter()
                .filter_map(|(key, model)| {
                    let provider = model.provider.load_full()?;
                    Some((
                        key.clone(),
                        ModelUsage {
                            provider_id: (*provider).clone(),
                            calls: read(&model.attempts.calls),
                            failed_calls: read(&model.attempts.failures),
                            tokens: read(&model.attempts.tokens),
                            last_latency_ms: read(&model.last_latency_ms),
                        },
                    ))
                })
                .collect(),
        }
    }
}

struct TracedStream {
    // Dropping the transport records final usage before emitting its trace.
    stream: Option<SegmentStream>,
    trace: Option<AttemptTrace>,
}

impl SegmentSource for TracedStream {
    fn next(
        &mut self,
    ) -> BoxFuture<'_, Result<Option<pcs_core::schema::PerformativeSegment>, PcsError>> {
        Box::pin(async move {
            let Some(stream) = &mut self.stream else {
                return Ok(None);
            };
            let result = stream.next().await;
            if !matches!(result, Ok(Some(_))) {
                self.stream = None;
                if let Some(trace) = self.trace.take() {
                    return trace.complete(result);
                }
            }
            result
        })
    }
}

impl GeneratorPort for ModelRouter {
    fn generate<'a>(
        &'a self,
        input: &'a GeneratorInput<'a>,
        qos: QoSClass,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GenerationOutput, PcsError>> {
        Box::pin(async move {
            let table = self.current_table();
            let logical = self.logical();
            let route = table.route_for(&input.task);
            let fallback_allowed = route.map_or(true, |r| r.spec.fallback_to_offline);
            if self.offline && !input.attachments.is_empty() {
                return Err(inference("offline generator cannot consume media", false));
            }
            if self.offline {
                let trace = self.trace(&logical, &input.task, qos, None, 0);
                return trace.complete(self.fallback_generator.generate(input, qos, cancel).await);
            }
            let mut last_error = None;
            if let Some(route) = route {
                for (index, candidate) in route.candidates.iter().enumerate() {
                    if !accepts_media(
                        &candidate.provider,
                        &candidate.model,
                        Operation::Generate,
                        input.attachments.iter().cloned(),
                    ) {
                        continue;
                    }
                    if candidate.provider.protocol == ProviderProtocol::Mock {
                        let trace = self.trace(&logical, &input.task, qos, Some(candidate), index);
                        return trace
                            .complete(self.fallback_generator.generate(input, qos, cancel).await);
                    }
                    if !candidate.provider.is_credential_ready() {
                        continue;
                    }
                    let opts = GenerationOptions::resolve(&candidate.model, &route.spec);
                    let trace = self.trace(&logical, &input.task, qos, Some(candidate), index);
                    let recorder = self
                        .usage
                        .observing(trace.used.clone(), logical.activity.is_some())
                        .metered(trace.meter.clone());
                    let result = generate_with_provider(
                        self.transport(&recorder),
                        &candidate.provider,
                        &candidate.model,
                        opts,
                        input,
                        qos,
                        cancel.clone(),
                    )
                    .await;
                    match trace.complete(result) {
                        Ok(output) => return Ok(output),
                        Err(error) if can_retry_next(&error) && !cancel.is_cancelled() => {
                            tracing::warn!(
                                task = %input.task,
                                model = %candidate.model.id,
                                %error,
                                "primary generator failed with retriable error; trying fallback"
                            );
                            last_error = Some(error);
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
            if fallback_allowed && input.attachments.is_empty() {
                let trace = self.trace(
                    &logical,
                    &input.task,
                    qos,
                    None,
                    route.map_or(0, |r| r.candidates.len()),
                );
                return trace.complete(self.fallback_generator.generate(input, qos, cancel).await);
            }
            Err(last_error.unwrap_or_else(|| {
                inference(
                    format!(
                        "no ready input-compatible model candidate for task '{}'",
                        input.task
                    ),
                    false,
                )
            }))
        })
    }

    fn stream<'a>(
        &'a self,
        input: &'a GeneratorInput<'a>,
        qos: QoSClass,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<SegmentStream, PcsError>> {
        Box::pin(async move {
            let table = self.current_table();
            let logical = self.logical();
            let route = table.route_for(&input.task);
            let fallback_allowed = route.map_or(true, |r| r.spec.fallback_to_offline);
            if self.offline && !input.attachments.is_empty() {
                return Err(inference("offline generator cannot consume media", false));
            }
            if self.offline {
                let trace = self.trace(&logical, &input.task, qos, None, 0);
                return trace.stream(self.fallback_generator.stream(input, qos, cancel).await);
            }
            let mut last_error = None;
            if let Some(route) = route {
                for (index, candidate) in route.candidates.iter().enumerate() {
                    if !accepts_media(
                        &candidate.provider,
                        &candidate.model,
                        Operation::Generate,
                        input.attachments.iter().cloned(),
                    ) {
                        continue;
                    }
                    if candidate.provider.protocol == ProviderProtocol::Mock {
                        let trace = self.trace(&logical, &input.task, qos, Some(candidate), index);
                        return trace
                            .stream(self.fallback_generator.stream(input, qos, cancel).await);
                    }
                    if !candidate.provider.is_credential_ready() {
                        continue;
                    }
                    let opts = GenerationOptions::resolve(&candidate.model, &route.spec);
                    let trace = self.trace(&logical, &input.task, qos, Some(candidate), index);
                    let recorder = self
                        .usage
                        .observing(trace.used.clone(), logical.activity.is_some())
                        .metered(trace.meter.clone());
                    let result = stream_with_provider(
                        self.transport(&recorder),
                        &candidate.provider,
                        &candidate.model,
                        opts,
                        input,
                        qos,
                        cancel.clone(),
                    )
                    .await;
                    match trace.stream(result) {
                        Ok(stream) => return Ok(stream),
                        Err(error) if can_retry_next(&error) && !cancel.is_cancelled() => {
                            tracing::warn!(
                                task = %input.task,
                                model = %candidate.model.id,
                                %error,
                                "primary stream failed with retriable error; trying fallback"
                            );
                            last_error = Some(error);
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
            if fallback_allowed && input.attachments.is_empty() {
                let trace = self.trace(
                    &logical,
                    &input.task,
                    qos,
                    None,
                    route.map_or(0, |r| r.candidates.len()),
                );
                return trace.stream(self.fallback_generator.stream(input, qos, cancel).await);
            }
            Err(last_error.unwrap_or_else(|| {
                inference(
                    format!(
                        "no ready input-compatible streaming candidate for task '{}'",
                        input.task
                    ),
                    false,
                )
            }))
        })
    }
}

impl JudgePort for ModelRouter {
    fn evaluate<'a>(
        &'a self,
        task: ModelTaskRole,
        input: &'a JudgeInput<'a>,
        qos: QoSClass,
    ) -> BoxFuture<'a, Result<JudgeVerdict, PcsError>> {
        Box::pin(async move {
            let table = self.current_table();
            let logical = self.logical();
            let route = table.route_for(&task);
            let fallback_allowed = route.map_or(true, |r| r.spec.fallback_to_offline);
            let has_media = input.media_refs().next().is_some();
            if self.offline && has_media {
                return Err(inference("offline judge cannot consume media", false));
            }
            if self.offline {
                let trace = self.trace(&logical, &task, qos, None, 0);
                return trace.complete(self.fallback_judge.evaluate(task, input, qos).await);
            }
            let mut last_error = None;
            let mut fallback_verdict: Option<JudgeVerdict> = None;
            if let Some(route) = route {
                for (index, candidate) in route.candidates.iter().enumerate() {
                    if !accepts_media(
                        &candidate.provider,
                        &candidate.model,
                        Operation::Judge,
                        input.media_refs(),
                    ) {
                        continue;
                    }
                    if !candidate.provider.is_credential_ready() {
                        continue;
                    }
                    let trace = self.trace(&logical, &task, qos, Some(candidate), index);
                    let recorder = self
                        .usage
                        .observing(trace.used.clone(), logical.activity.is_some())
                        .metered(trace.meter.clone());
                    let result = match candidate.provider.protocol {
                        ProviderProtocol::TypesafeJev => {
                            evaluate_jev(
                                self.transport(&recorder),
                                &candidate.provider,
                                &candidate.model,
                                task.clone(),
                                input,
                                qos,
                            )
                            .await
                        }
                        ProviderProtocol::OpenAiCompat
                        | ProviderProtocol::Anthropic
                        | ProviderProtocol::Gemini => {
                            evaluate_via_generator(
                                self.transport(&recorder),
                                &candidate.provider,
                                &candidate.model,
                                &route.spec,
                                task.clone(),
                                input,
                                qos,
                            )
                            .await
                        }
                        ProviderProtocol::Mock => {
                            self.fallback_judge.evaluate(task.clone(), input, qos).await
                        }
                    };
                    match trace.complete(result) {
                        Ok(verdict) => {
                            if fallback_verdict.as_ref().map_or(true, |previous| {
                                verdict.gear_confidence > previous.gear_confidence
                            }) {
                                fallback_verdict = Some(verdict);
                            }
                            let needs_review = fallback_verdict
                                .as_ref()
                                .is_some_and(|best| best.gear_confidence < table.confidence_low);
                            if !needs_review
                                || !route.candidates[index + 1..]
                                    .iter()
                                    .any(|next| next.provider.is_credential_ready())
                            {
                                break;
                            }
                        }
                        Err(error) if fallback_verdict.is_some() => {
                            tracing::warn!(
                                task = %task,
                                model = %candidate.model.id,
                                %error,
                                "judge review failed; keeping previous verdict"
                            );
                            break;
                        }
                        Err(error) if can_retry_next(&error) => {
                            tracing::warn!(
                                task = %task,
                                model = %candidate.model.id,
                                %error,
                                "judge candidate failed with retriable error; trying fallback"
                            );
                            last_error = Some(error);
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
            if let Some(verdict) = fallback_verdict {
                return Ok(verdict);
            }
            if fallback_allowed && !has_media {
                let trace = self.trace(
                    &logical,
                    &task,
                    qos,
                    None,
                    route.map_or(0, |r| r.candidates.len()),
                );
                return trace.complete(self.fallback_judge.evaluate(task, input, qos).await);
            }
            Err(last_error.unwrap_or_else(|| {
                inference(
                    format!("no ready input-compatible judge candidate for task '{task}'"),
                    false,
                )
            }))
        })
    }
}

impl EmbeddingPort for ModelRouter {
    fn embed<'a>(
        &'a self,
        text: &'a str,
        qos: QoSClass,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Vec<f32>, PcsError>> {
        self.embed_media(text, &[], qos, cancel)
    }

    fn embed_media<'a>(
        &'a self,
        text: &'a str,
        attachments: &'a [pcs_core::schema::MediaRef],
        qos: QoSClass,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Vec<f32>, PcsError>> {
        Box::pin(async move {
            let table = self.current_table();
            let logical = self.logical();
            let task = ModelTaskRole::MemoryEmbedder;
            let route = table.route_for(&task);
            let fallback_allowed = route.map_or(true, |r| r.spec.fallback_to_offline);
            if self.offline && !attachments.is_empty() {
                return Err(inference("offline embedder cannot consume media", false));
            }
            if self.offline {
                let trace = self.trace(&logical, &task, qos, None, 0);
                return trace.complete(self.fallback_embedder.embed(text, qos, cancel).await);
            }
            let mut last_error = None;
            if let Some(route) = route {
                for (index, candidate) in route.candidates.iter().enumerate() {
                    if !accepts_media(
                        &candidate.provider,
                        &candidate.model,
                        Operation::Embed,
                        attachments.iter().cloned(),
                    ) {
                        continue;
                    }
                    if candidate.provider.protocol == ProviderProtocol::Mock {
                        let trace = self.trace(&logical, &task, qos, Some(candidate), index);
                        return trace
                            .complete(self.fallback_embedder.embed(text, qos, cancel).await);
                    }
                    if !candidate.provider.is_credential_ready() {
                        continue;
                    }
                    if cancel.is_cancelled() {
                        return Err(PcsError::Cancelled("embedding cancelled".into()));
                    }
                    let scope = logical.origin.as_ref().filter(|_| {
                        logical.activity.is_some() && text.len() <= 65536 && attachments.len() <= 16
                    });
                    if let Some(o) = scope {
                        if let Some(hit) = self
                            .vectors
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .iter()
                            .find(|e| e.matches(&table, o, index, text, attachments))
                        {
                            return Ok(hit.vector.clone());
                        }
                    }
                    let trace = self.trace(&logical, &task, qos, Some(candidate), index);
                    let recorder = self
                        .usage
                        .observing(trace.used.clone(), logical.activity.is_some())
                        .metered(trace.meter.clone());
                    let result = embed_with_provider(
                        self.transport(&recorder),
                        &candidate.provider,
                        &candidate.model,
                        table.embedding_dimension,
                        (text, attachments),
                        qos,
                        cancel.clone(),
                    )
                    .await;
                    match trace.complete(result) {
                        Ok(vec) => {
                            if let Some(o) = scope.filter(|_| !cancel.is_cancelled()) {
                                let mut vectors =
                                    self.vectors.lock().unwrap_or_else(PoisonError::into_inner);
                                if vectors.len() >= 8 {
                                    vectors.pop_front();
                                }
                                vectors.push_back(CachedEmbedding {
                                    table: Arc::downgrade(&table),
                                    scope: (o.arena.clone(), o.seq, o.label.clone()),
                                    index,
                                    input: text.to_owned(),
                                    media: attachments.to_vec(),
                                    vector: vec.clone(),
                                });
                            }
                            return Ok(vec);
                        }
                        Err(error) if can_retry_next(&error) && !cancel.is_cancelled() => {
                            last_error = Some(error);
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
            if fallback_allowed && attachments.is_empty() {
                let trace = self.trace(
                    &logical,
                    &task,
                    qos,
                    None,
                    route.map_or(0, |r| r.candidates.len()),
                );
                return trace.complete(self.fallback_embedder.embed(text, qos, cancel).await);
            }
            Err(last_error.unwrap_or_else(|| {
                inference(
                    "no ready input-compatible embedding candidate for memory_embedder",
                    false,
                )
            }))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use pcs_core::{
        bus::{ControlEvent, MetabolicUsage, ReliableControlBus, TelemetryBroadcast},
        ports::PromptSegments,
        schema::{
            ActionDescriptor, AuthScheme, Gear, ModelRoutingConfig, OpenAiApiMode,
            OpenAiDialectOverride, OpenAiSystemRole, OpenAiTokenField, PersonaManifest,
            ProviderSpec, RuntimeSnapshot, SeedLoreFile, StructuredOutputMode,
        },
        security::IntegrityLevel,
        state::create_state_slot,
    };
    use serde_json::{json, Value};

    use super::*;
    use crate::{
        mock_drivers::{MockEmbedder, MockGenerator, MockJudge},
        protocols::test_http,
    };

    fn test_runtime(
        routing: ModelRoutingConfig,
    ) -> Result<RuntimeConfig, Box<dyn std::error::Error>> {
        let mut config: RuntimeConfig = serde_json::from_value(json!({
            "schema_version": "0.4",
            "active_persona": "personas/default.toml",
            "seed_lore_file": "personas/default_seeds.toml",
            "sqlite_path": "test.sqlite3",
            "config_debounce_ms": 100,
            "control_plane": {
                "enabled": false,
                "bind_addr": "127.0.0.1:8787",
                "auth_token_env": "",
                "allow_unauthenticated_local_control": false
            },
            "qos": {
                "max_concurrent_requests": 2,
                "realtime_reserved_slots": 1,
                "preempt_wait_ms": 80
            },
            "system_one": {
                "confidence_low": 0.35,
                "confidence_high": 0.80
            }
        }))?;
        config.model_routing = routing;
        Ok(config)
    }

    fn test_fallbacks(dim: usize) -> Result<OfflineFallbacks, PcsError> {
        Ok(OfflineFallbacks {
            judge: Arc::new(MockJudge::default()),
            generator: Arc::new(MockGenerator::default()),
            embedder: Arc::new(MockEmbedder::new(dim)?),
        })
    }

    fn test_judge_router(
        config: &RuntimeConfig,
    ) -> Result<ModelRouter, Box<dyn std::error::Error>> {
        Ok(ModelRouter::from_config(
            Client::builder().no_proxy().build()?,
            config,
            TieredQoSLimiter::new(1, 1, Duration::from_millis(80))?,
            UsageReporter::new(ReliableControlBus::new(TelemetryBroadcast::new())),
            false,
            test_fallbacks(2)?,
        )?)
    }

    #[tokio::test]
    async fn scoped_embedding_receipts_and_logical_cost() -> Result<(), Box<dyn std::error::Error>>
    {
        use pcs_core::{
            bus::RequestOrigin,
            security::{ConfidentialityScope, SecurityLabel},
        };
        let (endpoint, request) = test_http::json(
            r#"{"data":[{"index":0,"embedding":[0.25,0.75]}],"usage":{"total_tokens":7}}"#,
        )?;
        let config = test_runtime(serde_json::from_value(json!({
            "providers":[{"id":"local","preset":"openai","endpoint":endpoint,"auth_required":false}],
            "models":[{"id":"vector","provider":"local","remote_name":"e","kind":"embedding","dimension":2,"capabilities":["embedding"]}],
            "routes":{"memory_embedder":{"models":["vector"],"fallback_to_offline":false}}
        }))?)?;
        let snapshot = RuntimeSnapshot {
            config,
            persona: toml::from_str(include_str!("../../../config/personas/default.toml"))?,
            seeds: SeedLoreFile::default(),
        };
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let inbox = bus.subscribe("effort")?;
        let mut events = bus.telemetry().subscribe();
        let (reader, mut writer) = create_state_slot(snapshot);
        let router = ModelRouter::from_snapshot(
            Client::builder().no_proxy().build()?,
            reader.load(),
            Some(reader.clone()),
            TieredQoSLimiter::new(1, 1, Duration::from_millis(80))?,
            UsageReporter::new(bus),
            false,
            test_fallbacks(2)?,
        )?;
        let label = SecurityLabel {
            integrity: IntegrityLevel::TrustedPeer,
            confidentiality: ConfidentialityScope::Public,
        };
        let origin = RequestOrigin::new(
            &"session".into(),
            8,
            &label,
            Some(uuid::Uuid::now_v7()),
            None,
        );
        let run =
            || origin.scope(router.embed("matched", QoSClass::Realtime, CancellationToken::new()));
        assert_eq!(run().await?, vec![0.25, 0.75]);
        let _ = request.await??;
        assert_eq!(run().await?, vec![0.25, 0.75]);
        let usage = router.usage_snapshot();
        assert_eq!(
            (
                usage.total_calls,
                usage.reported_calls,
                usage.by_kind["embedding"].tokens
            ),
            (1, 1, 7)
        );
        assert!(inbox.try_recv().is_none());
        assert!(
            matches!(events.try_recv()?.as_ref(),TelemetryEvent::ModelCallTrace{trigger_seq:Some(8),wave_id, logical_id,..} if *wave_id==origin.wave && *logical_id!=origin.request)
        );
        let table = router.current_table();
        {
            let cache = router
                .vectors
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let hit = cache.front().ok_or("not cached")?;
            let mut foreign = origin.clone();
            foreign.seq += 1;
            assert!(!hit.matches(&table, &foreign, 0, "matched", &[]));
            foreign = origin.clone();
            foreign.arena = "elsewhere".into();
            assert!(!hit.matches(&table, &foreign, 0, "matched", &[]));
            foreign = origin.clone();
            foreign.label.integrity = IntegrityLevel::UntrustedExternal;
            assert!(!hit.matches(&table, &foreign, 0, "matched", &[]));
            assert!(!hit.matches(&table, &origin, 1, "matched", &[]));
            assert!(!hit.matches(&table, &origin, 0, "another", &[]));
            assert!(!hit.matches(
                &table,
                &origin,
                0,
                "matched",
                &[pcs_core::schema::MediaRef {
                    id: uuid::Uuid::nil(),
                    media_type: "image/png".into()
                }]
            ));
            writer.publish((*reader.load()).clone());
            assert!(!hit.matches(&router.current_table(), &origin, 0, "matched", &[]));
        }
        for _ in 0..2 {
            origin
                .scope(async {
                    let logical = router.logical();
                    for index in 0..2 {
                        let trace = router.trace(
                            &logical,
                            &ModelTaskRole::AttentionJudge,
                            QoSClass::Realtime,
                            None,
                            index,
                        );
                        drop(trace);
                    }
                })
                .await;
        }
        assert!(
            matches!(inbox.try_recv().as_deref(),Some(ControlEvent::CognitiveWork{units,..}) if units.trusted_cost==1)
        );
        assert!(inbox.try_recv().is_none());
        assert!(RequestOrigin::current().is_none());
        assert_eq!(router.usage_snapshot().reported_calls, 1);
        assert_eq!(router.usage_snapshot().by_kind["offline"].reported_calls, 0);
        for _ in 0..4 {
            assert!(
                matches!(events.try_recv()?.as_ref(),TelemetryEvent::ModelCallTrace{logical_id,..} if *logical_id==origin.request)
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn signed_plan_has_one_request_but_distinct_attempts_and_subtasks(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::{
            bus::RequestOrigin,
            security::{ConfidentialityScope, SecurityLabel},
        };
        let config = test_runtime(serde_json::from_value(json!({
            "providers":[{"id":"local","preset":"openai","endpoint":"http://127.0.0.1","auth_required":false}],
            "models":[{"id":"vector","provider":"local","remote_name":"e","kind":"embedding","dimension":2,"capabilities":["embedding"]}],
            "routes":{"memory_embedder":{"models":["vector"],"fallback_to_offline":false}}
        }))?)?;
        let router = test_judge_router(&config)?;
        let label = SecurityLabel {
            integrity: IntegrityLevel::TrustedPeer,
            confidentiality: ConfidentialityScope::Public,
        };
        let origin =
            RequestOrigin::new(&"test".into(), 8, &label, Some(uuid::Uuid::now_v7()), None);
        let trace = |logical: &LogicalCall, role, index| {
            router.trace(logical, &role, QoSClass::Realtime, None, index)
        };
        let call = origin.scope(async { router.logical() }).await;
        let first = trace(&call, ModelTaskRole::ExecutivePlanner, 0);
        let next = trace(&call, ModelTaskRole::ExecutivePlanner, 1);
        assert_eq!(first.logical_id, origin.request);
        assert_eq!(first.logical_id, next.logical_id);
        assert_ne!(first.attempt_id, next.attempt_id);
        for role in [
            ModelTaskRole::SkillPlanner,
            ModelTaskRole::MemoryCompactor,
            ModelTaskRole::MemoryEmbedder,
        ] {
            let nested = origin.scope(async { router.logical() }).await;
            assert_eq!(trace(&nested, role, 0).logical_id, nested.id);
            assert_ne!(nested.id, first.logical_id);
        }
        for (wave, task) in [(None, None), (origin.wave, Some(uuid::Uuid::now_v7()))] {
            let child = RequestOrigin::new(&origin.arena, 8, &label, wave, task);
            let nested = child.scope(async { router.logical() }).await;
            assert_eq!(
                trace(&nested, ModelTaskRole::ExecutivePlanner, 0).logical_id,
                nested.id
            );
            assert_ne!(nested.id, child.request);
        }
        Ok(())
    }

    #[test]
    fn model_router_rejects_embedding_only_model_in_chat_or_judge_routes(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let routing: ModelRoutingConfig = serde_json::from_value(json!({
            "providers": [
                {"id":"chat", "preset":"openai", "auth_required":false},
                {"id":"jev", "preset":"typesafe_jev", "auth_required":false}
            ],
            "models": [{
                "id":"embed", "provider":"chat", "remote_name":"embedding",
                "capabilities":["embedding"], "dimension":2
            }]
        }))?;
        let mut config = test_runtime(routing)?;
        for role in [
            "language_speaker",
            "executive_planner",
            "skill_planner",
            "memory_compactor",
            "introspection_reviewer",
            "attention_judge",
            "memory_retention_judge",
        ] {
            config.model_routing.routes.insert(
                role.into(),
                TaskRouteSpec {
                    models: vec!["embed".into()],
                    ..TaskRouteSpec::default()
                },
            );
            assert!(
                matches!(compile_routing_config(&config), Err(PcsError::Config(message))
                if message.contains(role) && message.contains("capability"))
            );
            config.model_routing.routes.remove(role);
        }
        config.model_routing.models[0].provider = "jev".into();
        assert!(
            matches!(compile_routing_config(&config), Err(PcsError::Config(message))
            if message.contains("typesafe_jev") && message.contains("does not support embeddings"))
        );
        Ok(())
    }

    fn compile_kinds(models: serde_json::Value, routes: serde_json::Value) -> Result<(), PcsError> {
        let mut all = vec![json!({
            "id":"base_embed","provider":"openai","remote_name":"emb","kind":"embedding","dimension":2
        })];
        all.extend(models.as_array().cloned().unwrap_or_default());
        let mut route_table = serde_json::Map::new();
        route_table.insert("memory_embedder".into(), json!({"models":["base_embed"]}));
        if let Some(extra) = routes.as_object() {
            route_table.extend(extra.clone());
        }
        let routing: ModelRoutingConfig = serde_json::from_value(json!({
            "providers": [
                {"id":"openai","preset":"openai","auth_required":false},
                {"id":"claude","preset":"anthropic","auth_required":false},
                {"id":"jev","preset":"typesafe_jev","auth_required":false},
                {"id":"mock","preset":"mock"}
            ],
            "models": all,
            "routes": route_table,
        }))
        .map_err(|error| PcsError::Config(error.to_string()))?;
        compile_routing_config(&test_runtime(routing).map_err(|e| PcsError::Config(e.to_string()))?)
            .map(|_| ())
    }

    fn config_message(result: Result<(), PcsError>) -> String {
        match result {
            Err(PcsError::Config(message)) => message,
            other => format!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn explicit_kind_rules_are_enforced_per_model() {
        let mismatched = config_message(compile_kinds(
            json!([{"id":"m","provider":"claude","remote_name":"x","kind":"embedding","dimension":2}]),
            json!({}),
        ));
        assert_eq!(
            mismatched,
            "model 'm' kind 'embedding' is not supported by anthropic provider 'claude'"
        );
        let judge_on_openai = config_message(compile_kinds(
            json!([{"id":"m","provider":"openai","remote_name":"x","kind":"judge"}]),
            json!({}),
        ));
        assert!(judge_on_openai.contains("kind 'judge' is not supported by open_ai_compat"));
        for (model, needle) in [
            (
                json!({"id":"m","provider":"openai","remote_name":"x","kind":"embedding"}),
                "must specify a positive dimension",
            ),
            (
                json!({"id":"m","provider":"openai","remote_name":"x","kind":"embedding","dimension":2,"capabilities":["text"]}),
                "must not declare text or system_one",
            ),
            (
                json!({"id":"m","provider":"openai","remote_name":"x","kind":"chat","dimension":2}),
                "must not set dimension",
            ),
            (
                json!({"id":"m","provider":"openai","remote_name":"x","kind":"chat","request_dimension":true}),
                "must not set request_dimension",
            ),
            (
                json!({"id":"m","provider":"openai","remote_name":"x","kind":"chat","capabilities":["embedding"]}),
                "must not declare embedding capability",
            ),
            (
                json!({"id":"m","provider":"openai","remote_name":"x","request_dimension":true}),
                "request_dimension requires an embedding model",
            ),
            (
                json!({"id":"m","provider":"openai","remote_name":"x","display_name":"n".repeat(201)}),
                "display_name must be at most 200",
            ),
            (
                json!({"id":"m","provider":"openai","remote_name":"x","metadata":{"context_window":0}}),
                "metadata numeric fields must be positive",
            ),
            (
                json!({"id":"m","provider":"openai","remote_name":"x","metadata":{"supported_dimensions":[4,0]}}),
                "supported_dimensions must be positive",
            ),
            (
                json!({"id":"m","provider":"openai","remote_name":"x","metadata":{"input_modalities":["x".repeat(33)]}}),
                "metadata modalities allow",
            ),
        ] {
            let message = config_message(compile_kinds(json!([model]), json!({})));
            assert!(message.contains(needle), "{needle}: {message}");
        }
        assert!(compile_kinds(
            json!([
                {"id":"e","provider":"openai","remote_name":"e3","kind":"embedding","dimension":2,"request_dimension":true,
                 "display_name":"Embed","metadata":{"max_dimension":2,"input_modalities":["text"],"source":"manual"}},
                {"id":"c","provider":"openai","remote_name":"c3","kind":"chat","capabilities":["streaming"]},
                {"id":"j","provider":"jev","remote_name":"jev-latest","kind":"judge"},
                {"id":"legacy","provider":"openai","remote_name":"l","capabilities":["text","streaming"]}
            ]),
            json!({}),
        )
        .is_ok());
    }

    #[test]
    fn route_roles_accept_only_compatible_kinds_with_legacy_clauses() {
        let models = json!([
            {"id":"chat","provider":"openai","remote_name":"c","kind":"chat"},
            {"id":"judge","provider":"jev","remote_name":"j","kind":"judge"},
            {"id":"embed","provider":"openai","remote_name":"e","kind":"embedding","dimension":2},
            {"id":"flag_embed","provider":"openai","remote_name":"fe","capabilities":["embedding","text"],"dimension":2},
            {"id":"legacy_jev","provider":"jev","remote_name":"lj","capabilities":["system_one"]}
        ]);
        let route = |role: &str, id: &str| json!({ role: {"models":[id]} });
        for (role, ok_ids, bad) in [
            (
                "attention_judge",
                vec!["chat", "judge", "legacy_jev"],
                ("embed", "accepts judge or chat"),
            ),
            (
                "memory_retention_judge",
                vec!["chat", "judge"],
                ("embed", "is embedding"),
            ),
            (
                "executive_planner",
                vec!["chat"],
                ("judge", "accepts chat, model 'judge' is judge"),
            ),
            (
                "language_speaker",
                vec!["chat"],
                ("embed", "accepts chat, model 'embed' is embedding"),
            ),
            (
                "skill_planner",
                vec!["chat"],
                ("legacy_jev", "(inferred from capability flags)"),
            ),
            ("memory_compactor", vec!["chat"], ("judge", "is judge")),
            (
                "introspection_reviewer",
                vec!["chat"],
                ("embed", "is embedding"),
            ),
            (
                "memory_embedder",
                vec!["embed", "flag_embed"],
                ("chat", "accepts embedding, model 'chat' is chat"),
            ),
        ] {
            for id in ok_ids {
                let result = compile_kinds(models.clone(), route(role, id));
                // The shared-dimension rule is orthogonal; both embedders use dimension 2.
                assert!(result.is_ok(), "{role} <- {id}: {result:?}");
            }
            let message = config_message(compile_kinds(models.clone(), route(role, bad.0)));
            assert!(message.contains(&format!("route '{role}'")), "{message}");
            assert!(message.contains(bad.1), "{role}: {message}");
        }
        // Custom roles are unconstrained.
        assert!(compile_kinds(models, route("custom_task", "judge")).is_ok());
    }

    #[tokio::test]
    async fn reception_is_optional_and_never_drives_a_review(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::schema::{Reception, TurnEntry, TurnRole};
        use pcs_core::security::{ConfidentialityScope, SecurityLabel};

        let persona: PersonaManifest =
            toml::from_str(include_str!("../../../config/personas/default.toml"))?;
        let history = [TurnEntry {
            observation_kind: Default::default(),
            observation: None,
            role: TurnRole::Assistant,
            content: "UNIQUE_DELIVERED_TURN".into(),
            label: SecurityLabel {
                integrity: IntegrityLevel::TrustedPeer,
                confidentiality: ConfidentialityScope::Public,
            },
            attachments: vec![],
            arena_seq: 1,
            sender_anchor: None,
            interrupted: false,
            internal: false,
            unix_ts: pcs_core::clock::UnixMs(0),
        }];
        let welcome = json!({"choice":"welcome","confidence":0.8});
        let cases = [
            (false, Some(welcome.clone()), None),
            (true, Some(welcome), Some(Reception::Welcome)),
            (
                true,
                Some(json!({"choice":"decline","confidence":1})),
                Some(Reception::Decline),
            ),
            (true, None, None),
            (true, Some(json!(null)), None),
            (true, Some(json!([null, null, "welcome", 1])), None),
            (true, Some(json!({"choice":"unknown","confidence":1})), None),
            (
                true,
                Some(json!({"choice":"completed","confidence":1})),
                None,
            ),
            (true, Some(json!({"choice":"welcome"})), None),
            (
                true,
                Some(json!({"choice":"decline","confidence":"high"})),
                None,
            ),
            (
                true,
                Some(json!({"choice":"welcome","confidence":0.79})),
                None,
            ),
            (
                true,
                Some(json!({"choice":"decline","confidence":1.01})),
                None,
            ),
            (false, None, None),
        ];
        for (preset, capability) in [("typesafe_jev", "system_one"), ("openai", "text")] {
            let native = preset == "typesafe_jev";
            let responses = cases.iter().map(|(_, side, _)| {
                let mut result = if native {
                    json!({"salience":{"noul":0.8},"gear":{"choice":"gear0","confidence":0.91},"recall":{"noul":0.1}})
                } else {
                    json!({"salience":0.8,"gear":"gear0","gear_confidence":0.91,"needs_deep_recall":false,"preferred_action_id":"__pcs_no_action__","action_confidence":0.6,"affect_impulse":0})
                };
                if let Some(side) = side {
                    result["reception"] = side.clone();
                }
                let body = if native {
                    json!({"answers":result,"usage_tokens":7})
                } else {
                    json!({"choices":[{"index":0,"message":{"content":result.to_string()}}],"usage":{"total_tokens":7}})
                };
                (200, body.to_string())
            }).collect();
            let (endpoint, requests) = test_http::script(responses)?;
            let config = test_runtime(serde_json::from_value(json!({
                "providers":[
                    {"id":"local","preset":preset,"endpoint":endpoint,"auth_required":false},
                    {"id":"embed_provider","preset":"openai","endpoint":endpoint,"auth_required":false}
                ],
                "models":[
                    {"id":"first","provider":"local","remote_name":"first","capabilities":[capability]},
                    {"id":"review","provider":"local","remote_name":"review","capabilities":[capability]},
                    {"id":"embed","provider":"embed_provider","remote_name":"e","capabilities":["embedding"],"dimension":2}
                ],
                "routes":{"attention_judge":{"models":["first","review"],"fallback_to_offline":false},
                          "memory_embedder":{"models":["embed"]}}
            }))?)?;
            let router = test_judge_router(&config)?;
            for (enabled, _, expected) in &cases {
                let input = JudgeInput {
                    assess_reception: *enabled,
                    persona: &persona,
                    frozen_turns: &history,
                    percepts: &[],
                    actions: &[],
                };
                let verdict = router
                    .evaluate(ModelTaskRole::AttentionJudge, &input, QoSClass::Realtime)
                    .await?;
                assert_eq!(verdict.reception, *expected);
                assert_eq!((verdict.gear, verdict.gear_confidence), (Gear::Gear0, 0.91));
                assert_eq!(verdict.preferred_action_id, None);
            }
            let usage = router.usage_snapshot();
            assert_eq!(usage.total_calls, cases.len() as u64);
            assert_eq!(usage.total_tokens, 7 * cases.len() as u64);
            let requests = requests.await??;
            let off = &requests[0].body;
            let on = &requests[1].body;
            assert_eq!(off, &requests[cases.len() - 1].body);
            assert!(!off.contains("reception"));
            assert_eq!(on.matches("UNIQUE_DELIVERED_TURN").count(), 1);
            let delta = on.len() - off.len();
            eprintln!(
                "{preset}: {} -> {} request bytes (+{delta})",
                off.len(),
                on.len()
            );
            assert!(delta < 700);
            let old: Value = serde_json::from_str(off)?;
            let new: Value = serde_json::from_str(on)?;
            if native {
                assert_eq!(old["state"], new["state"]);
                assert_eq!(new["questions"]["reception"]["type"], "choice");
                assert_eq!(
                    new["questions"]["reception"]["criteria"]
                        .as_object()
                        .ok_or("no choices")?
                        .len(),
                    3
                );
            } else {
                assert_eq!(old["messages"][0], new["messages"][0]);
                let schema = &new["response_format"]["json_schema"]["schema"];
                assert!(schema["required"]
                    .as_array()
                    .ok_or("required")?
                    .contains(&json!("reception")));
                let side = &schema["properties"]["reception"];
                assert_eq!(
                    side["properties"]["choice"]["enum"],
                    json!(["welcome", "decline", "unknown"])
                );
                assert_eq!(side["required"], json!(["choice", "confidence"]));
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn jev_separates_attention_and_memory_retention_questions_and_cascades_on_low_confidence(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (attention, attention_req) = test_http::json(
            r#"{"answers":{
            "salience":{"noul":0.8}, "gear":{"choice":"gear0","confidence":0.20},
            "recall":{"noul":0.0}, "affect_impulse":{"score":3}
        }}"#,
        )?;
        let (review, review_req) = test_http::json(
            r#"{"choices":[{"index":0,"message":{"content":
            "{\"salience\":0.8,\"gear\":\"gear2\",\"gear_confidence\":0.91,\"needs_deep_recall\":true,\"preferred_action_id\":\"__pcs_no_action__\",\"action_confidence\":0.6,\"affect_impulse\":4}"
        }}]}"#,
        )?;
        let (memory, memory_req) = test_http::json(
            r#"{"answers":{
            "retain_worth":{"noul":0.50}, "epistemic_confidence":{"noul":0.35},
            "reception":{"choice":"welcome","confidence":1},
            "retention_decision":{"choice":"memory.invalidate/00000000-0000-0000-0000-000000000001","confidence":0.93}
        }}"#,
        )?;
        let (memory_review, memory_review_req) = test_http::json(
            r#"{"choices":[{"index":0,"message":{"content":
            "{\"salience\":0.49,\"gear\":\"gear2\",\"gear_confidence\":0.92,\"needs_deep_recall\":true,\"preferred_action_id\":\"memory.retain\",\"action_confidence\":0.6,\"affect_impulse\":3,\"reception\":{\"choice\":\"decline\",\"confidence\":1}}"
        }}]}"#,
        )?;
        let config = test_runtime(serde_json::from_value(json!({
            "providers": [
                {"id":"attention", "preset":"typesafe_jev", "endpoint": format!("{attention}/v1/systemone"), "auth_required":false},
                {"id":"review", "preset":"openai", "endpoint": review, "auth_required":false},
                {"id":"memory", "preset":"typesafe_jev", "endpoint": format!("{memory}/v1/systemone"), "auth_required":false},
                {"id":"memory_review", "preset":"openai", "endpoint": memory_review, "auth_required":false}
            ],
            "models": [
                {"id":"attention", "provider":"attention", "remote_name":"jev-attention", "capabilities":["system_one"]},
                {"id":"review", "provider":"review", "remote_name":"llm-review", "capabilities":["text"]},
                {"id":"memory", "provider":"memory", "remote_name":"jev-memory", "capabilities":["system_one"]},
                {"id":"memory_review", "provider":"memory_review", "remote_name":"llm-memory", "capabilities":["text"]},
                {"id":"embed", "provider":"review", "remote_name":"embed", "capabilities":["embedding"], "dimension":2}
            ],
            "routes": {
                "attention_judge":{"models":["attention","review"], "fallback_to_offline":false},
                "memory_retention_judge":{"models":["memory","memory_review"], "fallback_to_offline":false},
                "memory_embedder":{"models":["embed"]}
            }
        }))?)?;
        let router = test_judge_router(&config)?;
        assert_eq!(router.current_table().confidence_low, 0.35);
        let persona: PersonaManifest =
            toml::from_str(include_str!("../../../config/personas/default.toml"))?;
        let invalidate = "memory.invalidate/00000000-0000-0000-0000-000000000001";
        let actions = ["memory.retain", invalidate, "speak"].map(|id| ActionDescriptor {
            action_id: id.into(),
            description: format!("Allowed action {id}"),
            parameters_schema: Value::Null,
            min_integrity: IntegrityLevel::TrustedPeer,
            track_id: None,
        });
        let input = JudgeInput {
            assess_reception: false,
            persona: &persona,
            frozen_turns: &[],
            percepts: &[],
            actions: &actions,
        };
        let verdict = router
            .evaluate(ModelTaskRole::AttentionJudge, &input, QoSClass::Realtime)
            .await?;
        assert_eq!(
            (
                verdict.gear,
                verdict.gear_confidence,
                verdict.affect_impulse
            ),
            (Gear::Gear2, 0.91, 4)
        );
        assert!(verdict.needs_deep_recall);
        let requested: Value = serde_json::from_str(&attention_req.await??.body)?;
        let questions = requested["questions"]
            .as_object()
            .ok_or("missing attention questions")?;
        assert_eq!(questions.len(), 5);
        assert_eq!(questions["salience"]["type"], "noul");
        assert_eq!(questions["recall"]["type"], "noul");
        assert_eq!(
            questions["gear"]["criteria"]
                .as_object()
                .ok_or("missing gear choices")?
                .len(),
            4
        );
        assert_eq!(questions["affect_impulse"]["type"], "score");
        assert_eq!(
            questions["affect_impulse"]["criteria"]
                .as_array()
                .ok_or("missing scores")?
                .len(),
            5
        );
        let review: Value = serde_json::from_str(&review_req.await??.body)?;
        let instruction = review["messages"][0]["content"]
            .as_str()
            .ok_or("missing attention rubric")?;
        for term in [
            "gear0",
            "gear1",
            "gear2",
            "gear3",
            "过往约定",
            "affect_impulse",
            "<observed>",
        ] {
            assert!(instruction.contains(term), "missing {term}");
        }
        assert_eq!(
            review["response_format"]["json_schema"]["schema"]["properties"]["affect_impulse"],
            json!({"type":"integer","minimum":0,"maximum":4})
        );

        // Even a flagged input and an unsolicited answer cannot opt memory in.
        let input = JudgeInput {
            assess_reception: true,
            ..input
        };
        let verdict = router
            .evaluate(
                ModelTaskRole::MemoryRetentionJudge,
                &input,
                QoSClass::Background,
            )
            .await?;
        assert_eq!(
            (verdict.gear, verdict.salience, verdict.gear_confidence),
            (Gear::Gear2, 0.50, 0.35)
        );
        assert_eq!(
            verdict.preferred_action_id.as_ref().map(AsRef::as_ref),
            Some(invalidate)
        );
        assert_eq!(verdict.action_confidence, 0.93);
        assert_eq!(verdict.reception, None);
        assert!(!verdict.needs_deep_recall);
        let memory: Value = serde_json::from_str(&memory_req.await??.body)?;
        let questions = memory["questions"]
            .as_object()
            .ok_or("missing memory questions")?;
        assert_eq!(questions.len(), 3);
        assert_eq!(questions["retain_worth"]["type"], "noul");
        assert_eq!(questions["epistemic_confidence"]["type"], "noul");
        assert_eq!(questions["retention_decision"]["type"], "choice");
        let criteria = questions["retention_decision"]["criteria"]
            .as_object()
            .ok_or("missing retention choices")?;
        assert_eq!(criteria.len(), 3);
        for id in ["memory.retain", invalidate, "__pcs_no_action__"] {
            assert!(criteria.contains_key(id));
        }
        let mut config = config;
        let route = config
            .model_routing
            .routes
            .get_mut("memory_retention_judge")
            .ok_or("missing memory route")?;
        route.models.remove(0);
        let router = test_judge_router(&config)?;
        let verdict = router
            .evaluate(
                ModelTaskRole::MemoryRetentionJudge,
                &input,
                QoSClass::Background,
            )
            .await?;
        assert_eq!(
            (
                verdict.gear,
                verdict.affect_impulse,
                verdict.needs_deep_recall
            ),
            (Gear::Gear0, 0, false)
        );
        assert_eq!(verdict.reception, None);
        let memory_body = memory_review_req.await??.body;
        assert!(!memory_body.contains("reception"));
        let memory_review: Value = serde_json::from_str(&memory_body)?;
        let instruction = memory_review["messages"][0]["content"]
            .as_str()
            .ok_or("missing memory rubric")?;
        assert!(instruction.contains("跨会话保存价值"));
        assert!(instruction.contains("memory.invalidate/<uuid>"));
        Ok(())
    }

    #[tokio::test]
    async fn judge_review_keeps_the_previous_verdict_on_failure_or_lower_confidence(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let persona: PersonaManifest =
            toml::from_str(include_str!("../../../config/personas/default.toml"))?;
        let input = JudgeInput {
            assess_reception: false,
            persona: &persona,
            frozen_turns: &[],
            percepts: &[],
            actions: &[],
        };
        for fail in [true, false] {
            let (first, first_req) = test_http::json(
                r#"{"answers":{
                "salience":{"noul":0.8},"gear":{"choice":"gear2","confidence":0.30},
                "recall":{"noul":0.7},"affect_impulse":{"score":-1}
            }}"#,
            )?;
            let (review, review_req) = if fail {
                test_http::status(400, "{}")?
            } else {
                test_http::json(
                    r#"{"answers":{
                    "salience":{"noul":0.4},"gear":{"choice":"gear0","confidence":0.18},
                    "recall":{"noul":0.0}
                }}"#,
                )?
            };
            let config = test_runtime(serde_json::from_value(json!({
                "providers":[
                    {"id":"first","preset":"typesafe_jev","endpoint":first,"auth_required":false},
                    {"id":"review","preset":"typesafe_jev","endpoint":review,"auth_required":false},
                    {"id":"mock","preset":"mock"}
                ],
                "models":[
                    {"id":"first","provider":"first","remote_name":"jev-first","capabilities":["system_one"]},
                    {"id":"review","provider":"review","remote_name":"jev-review","capabilities":["system_one"]},
                    {"id":"embed","provider":"mock","remote_name":"embed","capabilities":["embedding"],"dimension":2}
                ],
                "routes":{
                    "attention_judge":{"models":["first","review"],"fallback_to_offline":false},
                    "memory_embedder":{"models":["embed"]}
                }
            }))?)?;
            let verdict = test_judge_router(&config)?
                .evaluate(ModelTaskRole::AttentionJudge, &input, QoSClass::Realtime)
                .await?;
            assert_eq!(
                (
                    verdict.gear,
                    verdict.gear_confidence,
                    verdict.affect_impulse
                ),
                (Gear::Gear2, 0.30, 0)
            );
            assert!(verdict.needs_deep_recall);
            first_req.await??;
            review_req.await??;
        }
        Ok(())
    }

    #[tokio::test]
    async fn routes_brain_regions_across_anthropic_gemini_responses_and_azure_dialects(
    ) -> Result<(), Box<dyn std::error::Error>> {
        std::env::set_var("PCS_TEST_MULTI_ANTHROPIC", "anth-secret");
        std::env::set_var("PCS_TEST_MULTI_OPENAI", "oa-secret");
        std::env::set_var("PCS_TEST_MULTI_GEMINI", "gem-secret");
        std::env::set_var("PCS_TEST_MULTI_AZURE", "az-secret");

        let (anth_ep, anth_req) = test_http::json(
            r#"{"content":[{"type":"thinking","text":"hidden"},{"type":"tool_use","name":"pcs_output","input":{"plan":"use_cache"}}],"usage":{"input_tokens":10,"output_tokens":5,"cache_read_input_tokens":20}}"#,
        )?;
        let (resp_ep, resp_req) = test_http::spawn(|socket| {
            test_http::start_sse(socket)?;
            test_http::sse_chunk(
                socket,
                b"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"Hello from \"}\n\n",
            )?;
            test_http::sse_chunk(
                socket,
                b"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"Responses.\"}\n\n",
            )?;
            test_http::finish_sse(
                socket,
                b"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"total_tokens\":19,\"input_tokens\":12,\"output_tokens\":7,\"output_tokens_details\":{\"reasoning_tokens\":3}}}}\n\n",
            )
        })?;
        let (gem_ep, gem_req) = test_http::json(
            r#"{"candidates":[{"content":{"parts":[{"text":"thought","thought":true},{"text":"{\"summary\":\"compact\"}"}]},"finishReason":"STOP"}],"usageMetadata":{"totalTokenCount":14,"promptTokenCount":7,"candidatesTokenCount":5,"thoughtsTokenCount":2}}"#,
        )?;
        let (az_ep, az_req) = test_http::json(
            r#"{"choices":[{"index":0,"message":{"content":"{\"salience\":0.92,\"gear\":\"gear2\",\"gear_confidence\":0.88,\"needs_deep_recall\":true,\"preferred_action_id\":\"__no_action__\",\"action_confidence\":0.0}"}}],"usage":{"total_tokens":22}}"#,
        )?;
        let (gem_emb_ep, gem_emb_req) = test_http::json(r#"{"embedding":{"values":[0.25,0.75]}}"#)?;

        let routing = ModelRoutingConfig {
            providers: vec![
                ProviderSpec {
                    display_name: None,
                    id: "anth".into(),
                    preset: Some("anthropic".into()),
                    protocol: None,
                    endpoint: Some(format!("{anth_ep}/v1")),
                    api_key: None,
                    api_key_env: Some("PCS_TEST_MULTI_ANTHROPIC".into()),
                    auth_required: None,
                    auth_scheme: None,
                    api_version: None,
                    timeout_ms: None,
                    dialect: None,
                    extra_headers: BTreeMap::new(),
                },
                ProviderSpec {
                    display_name: None,
                    id: "oa_resp".into(),
                    preset: Some("openai_responses".into()),
                    protocol: None,
                    endpoint: Some(format!("{resp_ep}/v1")),
                    api_key: None,
                    api_key_env: Some("PCS_TEST_MULTI_OPENAI".into()),
                    auth_required: None,
                    auth_scheme: None,
                    api_version: None,
                    timeout_ms: None,
                    dialect: None,
                    extra_headers: BTreeMap::new(),
                },
                ProviderSpec {
                    display_name: None,
                    id: "gem".into(),
                    preset: Some("gemini".into()),
                    protocol: None,
                    endpoint: Some(format!("{gem_ep}/v1beta")),
                    api_key: None,
                    api_key_env: Some("PCS_TEST_MULTI_GEMINI".into()),
                    auth_required: None,
                    auth_scheme: None,
                    api_version: None,
                    timeout_ms: None,
                    dialect: None,
                    extra_headers: BTreeMap::new(),
                },
                ProviderSpec {
                    display_name: None,
                    id: "gem_emb".into(),
                    preset: Some("gemini".into()),
                    protocol: None,
                    endpoint: Some(format!("{gem_emb_ep}/v1beta")),
                    api_key: None,
                    api_key_env: Some("PCS_TEST_MULTI_GEMINI".into()),
                    auth_required: None,
                    auth_scheme: None,
                    api_version: None,
                    timeout_ms: None,
                    dialect: None,
                    extra_headers: BTreeMap::new(),
                },
                ProviderSpec {
                    display_name: None,
                    id: "az".into(),
                    preset: Some("azure_openai".into()),
                    protocol: None,
                    endpoint: Some(format!("{az_ep}/openai/deployments/gpt4o")),
                    api_key: None,
                    api_key_env: Some("PCS_TEST_MULTI_AZURE".into()),
                    auth_required: None,
                    auth_scheme: Some(AuthScheme::ApiKeyHeader),
                    api_version: Some("2024-06-01".into()),
                    timeout_ms: None,
                    dialect: Some(OpenAiDialectOverride {
                        api_mode: Some(OpenAiApiMode::ChatCompletions),
                        system_role: Some(OpenAiSystemRole::Developer),
                        token_field: Some(OpenAiTokenField::MaxCompletionTokens),
                        structured_mode: Some(StructuredOutputMode::JsonSchema),
                        supports_stream_usage: None,
                        supports_temperature: Some(false),
                        strip_reasoning_content: None,
                    }),
                    extra_headers: BTreeMap::new(),
                },
            ],
            models: vec![
                ModelSpec {
                    kind: None,
                    display_name: None,
                    request_dimension: None,
                    metadata: None,
                    id: "m_anth".into(),
                    provider: "anth".into(),
                    remote_name: "claude-3-7-sonnet".into(),
                    capabilities: vec![
                        ModelCapability::Text,
                        ModelCapability::StructuredJson,
                        ModelCapability::PromptCacheBreakpoint,
                    ],
                    dimension: None,
                    temperature: None,
                    max_output_tokens: None,
                },
                ModelSpec {
                    kind: None,
                    display_name: None,
                    request_dimension: None,
                    metadata: None,
                    id: "m_resp".into(),
                    provider: "oa_resp".into(),
                    remote_name: "gpt-4o".into(),
                    capabilities: vec![ModelCapability::Text, ModelCapability::Streaming],
                    dimension: None,
                    temperature: None,
                    max_output_tokens: Some(128),
                },
                ModelSpec {
                    kind: None,
                    display_name: None,
                    request_dimension: None,
                    metadata: None,
                    id: "m_gem".into(),
                    provider: "gem".into(),
                    remote_name: "gemini-2.5-flash".into(),
                    capabilities: vec![ModelCapability::Text, ModelCapability::StructuredJson],
                    dimension: None,
                    temperature: None,
                    max_output_tokens: None,
                },
                ModelSpec {
                    kind: None,
                    display_name: None,
                    request_dimension: None,
                    metadata: None,
                    id: "m_gem_emb".into(),
                    provider: "gem_emb".into(),
                    remote_name: "text-embedding-004".into(),
                    capabilities: vec![ModelCapability::Embedding],
                    dimension: Some(2),
                    temperature: None,
                    max_output_tokens: None,
                },
                ModelSpec {
                    kind: None,
                    display_name: None,
                    request_dimension: None,
                    metadata: None,
                    id: "m_az".into(),
                    provider: "az".into(),
                    remote_name: "gpt-4o-judge".into(),
                    capabilities: vec![
                        ModelCapability::Text,
                        ModelCapability::StructuredJson,
                        ModelCapability::SystemOne,
                    ],
                    dimension: None,
                    temperature: None,
                    max_output_tokens: Some(200),
                },
            ],
            routes: BTreeMap::from([
                (
                    "executive_planner".into(),
                    TaskRouteSpec {
                        models: vec!["m_anth".into()],
                        fallback_to_offline: false,
                        temperature: None,
                        max_output_tokens: None,
                    },
                ),
                (
                    "language_speaker".into(),
                    TaskRouteSpec {
                        models: vec!["m_resp".into()],
                        fallback_to_offline: false,
                        temperature: None,
                        max_output_tokens: None,
                    },
                ),
                (
                    "memory_compactor".into(),
                    TaskRouteSpec {
                        models: vec!["m_gem".into()],
                        fallback_to_offline: false,
                        temperature: None,
                        max_output_tokens: None,
                    },
                ),
                (
                    "attention_judge".into(),
                    TaskRouteSpec {
                        models: vec!["m_az".into()],
                        fallback_to_offline: false,
                        temperature: Some(0.1),
                        max_output_tokens: None,
                    },
                ),
                (
                    "memory_embedder".into(),
                    TaskRouteSpec {
                        models: vec!["m_gem_emb".into()],
                        fallback_to_offline: false,
                        temperature: None,
                        max_output_tokens: None,
                    },
                ),
            ]),
        };

        let config = test_runtime(routing)?;
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let events = bus.subscribe("router-test")?;
        let mut traces = bus.telemetry().subscribe();
        let limiter = TieredQoSLimiter::new(2, 1, Duration::from_millis(80))?;
        let router = ModelRouter::from_config(
            Client::builder().no_proxy().build()?,
            &config,
            limiter.clone(),
            UsageReporter::new(bus),
            false,
            test_fallbacks(2)?,
        )?;

        // 1) ExecutivePlanner -> Anthropic + cache_control + forced tool_choice
        let exec_schema =
            json!({"type":"object","required":["plan"],"properties":{"plan":{"type":"string"}}});
        let exec_out = router
            .generate(
                &GeneratorInput {
                    attachments: &[],
                    task: ModelTaskRole::ExecutivePlanner,
                    prompt: "full",
                    segments: Some(PromptSegments {
                        persona: "SYS_PERSONA",
                        frozen_turns: "FROZEN_HISTORY",
                        ephemeral_tail: "NEW_INPUT",
                    }),
                    response_schema: Some(&exec_schema),
                },
                QoSClass::Realtime,
                CancellationToken::new(),
            )
            .await?;
        assert_eq!(exec_out.text, r#"{"plan":"use_cache"}"#);
        let anth_wire = anth_req.await??;
        assert!(anth_wire
            .headers
            .to_ascii_lowercase()
            .contains("x-api-key: anth-secret"));
        assert!(anth_wire
            .headers
            .to_ascii_lowercase()
            .contains("anthropic-version: 2023-06-01"));
        let anth_json: serde_json::Value = serde_json::from_str(&anth_wire.body)?;
        assert_eq!(anth_json["system"][0]["cache_control"]["type"], "ephemeral");
        assert_eq!(
            anth_json["messages"][0]["content"][0]["cache_control"]["type"],
            "ephemeral"
        );
        assert_eq!(anth_json["tool_choice"]["name"], "pcs_output");

        // 2) LanguageSpeaker -> OpenAI Responses API streaming
        let mut stream = router
            .stream(
                &GeneratorInput {
                    attachments: &[],
                    task: ModelTaskRole::LanguageSpeaker,
                    prompt: "hi",
                    segments: Some(PromptSegments {
                        persona: "SYS",
                        frozen_turns: "HIST",
                        ephemeral_tail: "NOW",
                    }),
                    response_schema: None,
                },
                QoSClass::Realtime,
                CancellationToken::new(),
            )
            .await?;
        let seg = stream.next().await?.ok_or("missing streamed segment")?;
        assert_eq!(seg.text, "Hello from Responses.");
        assert!(stream.next().await?.is_none());
        let resp_wire = resp_req.await??;
        assert!(resp_wire.request_line.starts_with("POST /v1/responses "));
        let resp_json: serde_json::Value = serde_json::from_str(&resp_wire.body)?;
        assert_eq!(resp_json["instructions"], "SYS");
        assert_eq!(resp_json["max_output_tokens"], 128);

        // 3) MemoryCompactor -> Gemini with sanitized schema
        let dirty_schema = json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "additionalProperties": false,
            "properties": {"summary": {"type": "string", "default": ""}}
        });
        let compact = router
            .generate(
                &GeneratorInput {
                    attachments: &[],
                    task: ModelTaskRole::MemoryCompactor,
                    prompt: "summarize",
                    segments: Some(PromptSegments {
                        persona: "COMPACT_SYS",
                        frozen_turns: "TURNS",
                        ephemeral_tail: "NOW",
                    }),
                    response_schema: Some(&dirty_schema),
                },
                QoSClass::Background,
                CancellationToken::new(),
            )
            .await?;
        assert_eq!(compact.text, r#"{"summary":"compact"}"#);
        let gem_wire = gem_req.await??;
        assert!(gem_wire
            .headers
            .to_ascii_lowercase()
            .contains("x-goog-api-key: gem-secret"));
        let gem_json: serde_json::Value = serde_json::from_str(&gem_wire.body)?;
        assert!(gem_json["generationConfig"]["responseSchema"]
            .get("$schema")
            .is_none());
        assert!(gem_json["generationConfig"]["responseSchema"]
            .get("additionalProperties")
            .is_none());

        // 4) AttentionJudge -> GenerativeJudgeBridge via Azure OpenAI dialect
        let persona: PersonaManifest =
            toml::from_str(include_str!("../../../config/personas/default.toml"))?;
        let verdict = router
            .evaluate(
                ModelTaskRole::AttentionJudge,
                &JudgeInput {
                    assess_reception: false,
                    persona: &persona,
                    frozen_turns: &[],
                    percepts: &[],
                    actions: &[],
                },
                QoSClass::Realtime,
            )
            .await?;
        assert_eq!(verdict.gear, Gear::Gear2);
        assert!(verdict.needs_deep_recall);
        let az_wire = az_req.await??;
        assert!(az_wire.request_line.contains("api-version=2024-06-01"));
        assert!(az_wire
            .headers
            .to_ascii_lowercase()
            .contains("api-key: az-secret"));
        let az_json: serde_json::Value = serde_json::from_str(&az_wire.body)?;
        assert_eq!(az_json["messages"][0]["role"], "developer");
        assert_eq!(az_json["max_completion_tokens"], 200);
        assert!(az_json.get("temperature").is_none());

        // 5) MemoryEmbedder -> Gemini embedContent
        let vec = router
            .embed(
                "hello memory",
                QoSClass::Background,
                CancellationToken::new(),
            )
            .await?;
        assert_eq!(vec, vec![0.25, 0.75]);
        let emb_wire = gem_emb_req.await??;
        let emb_json: serde_json::Value = serde_json::from_str(&emb_wire.body)?;
        assert_eq!(emb_json["outputDimensionality"], 2);

        assert_eq!(limiter.available_permits(), 2);
        let mut details = Vec::new();
        while let Ok(event) = traces.try_recv() {
            if let TelemetryEvent::ModelCallTrace { usage_details, .. } = event.as_ref() {
                assert_eq!(usage_details["official_endpoint"], false);
                assert_eq!(usage_details["sent"], true);
                details.push(usage_details.clone());
            }
        }
        assert_eq!(details.len(), 5);
        assert_eq!(details[0]["input"], 30);
        assert_eq!(details[0]["cached_input"], 20);
        assert_eq!(details[1]["reasoning"], 3);
        assert_eq!(details[1]["total"], 19);
        assert_eq!(details[1]["stream"], true);
        assert_eq!(details[2]["output"], 7);
        assert_eq!(details[2]["reasoning"], 2);
        assert!(details[4]["input"].is_null());
        let usage = events.try_recv().ok_or("missing folded usage event")?;
        assert!(matches!(
            usage.as_ref(),
            ControlEvent::MetabolicUsage(MetabolicUsage {
                external_cost: 90,
                trusted_cost: 0
            })
        ));
        assert!(events.try_recv().is_none());
        Ok(())
    }

    #[tokio::test]
    async fn falls_back_on_retriable_http_status_without_holding_qos_permit(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (fail_ep, fail_req) = test_http::status(429, r#"{"error":"rate_limited"}"#)?;
        let (ok_ep, ok_req) = test_http::json(
            r#"{"choices":[{"index":0,"message":{"content":"recovered"}}],"usage":{"total_tokens":7}}"#,
        )?;
        let routing = ModelRoutingConfig {
            providers: vec![
                ProviderSpec {
                    display_name: None,
                    id: "p_fail".into(),
                    preset: Some("ollama".into()),
                    protocol: None,
                    endpoint: Some(format!("{fail_ep}/v1")),
                    api_key: None,
                    api_key_env: None,
                    auth_required: Some(false),
                    auth_scheme: None,
                    api_version: None,
                    timeout_ms: None,
                    dialect: None,
                    extra_headers: BTreeMap::new(),
                },
                ProviderSpec {
                    display_name: None,
                    id: "p_ok".into(),
                    preset: Some("ollama".into()),
                    protocol: None,
                    endpoint: Some(format!("{ok_ep}/v1")),
                    api_key: Some("wire-test-sentinel".into()),
                    api_key_env: None,
                    auth_required: Some(true),
                    auth_scheme: Some(pcs_core::schema::AuthScheme::XApiKey),
                    api_version: None,
                    timeout_ms: None,
                    dialect: None,
                    extra_headers: BTreeMap::new(),
                },
            ],
            models: vec![
                ModelSpec {
                    kind: None,
                    display_name: None,
                    request_dimension: None,
                    metadata: None,
                    id: "m_fail".into(),
                    provider: "p_fail".into(),
                    remote_name: "m1".into(),
                    capabilities: vec![ModelCapability::Text],
                    dimension: None,
                    temperature: None,
                    max_output_tokens: None,
                },
                ModelSpec {
                    kind: None,
                    display_name: None,
                    request_dimension: None,
                    metadata: None,
                    id: "m_ok".into(),
                    provider: "p_ok".into(),
                    remote_name: "m2".into(),
                    capabilities: vec![ModelCapability::Text],
                    dimension: None,
                    temperature: None,
                    max_output_tokens: None,
                },
                ModelSpec {
                    kind: None,
                    display_name: None,
                    request_dimension: None,
                    metadata: None,
                    id: "m_emb".into(),
                    provider: "p_ok".into(),
                    remote_name: "emb".into(),
                    capabilities: vec![ModelCapability::Embedding],
                    dimension: Some(4),
                    temperature: None,
                    max_output_tokens: None,
                },
            ],
            routes: BTreeMap::from([
                (
                    "executive_planner".into(),
                    TaskRouteSpec {
                        models: vec!["m_fail".into(), "m_ok".into()],
                        fallback_to_offline: false,
                        temperature: None,
                        max_output_tokens: None,
                    },
                ),
                (
                    "memory_embedder".into(),
                    TaskRouteSpec {
                        models: vec!["m_emb".into()],
                        fallback_to_offline: true,
                        temperature: None,
                        max_output_tokens: None,
                    },
                ),
            ]),
        };
        let mut config = test_runtime(routing)?;
        config.qos.max_concurrent_requests = 1;
        config.qos.realtime_reserved_slots = 1;
        let limiter = TieredQoSLimiter::new(1, 1, Duration::from_millis(80))?;
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let mut traces = bus.telemetry().subscribe();
        let router = ModelRouter::from_config(
            Client::builder().no_proxy().build()?,
            &config,
            limiter.clone(),
            UsageReporter::new(bus),
            false,
            test_fallbacks(4)?,
        )?;

        let out = router
            .generate(
                &GeneratorInput {
                    attachments: &[],
                    task: ModelTaskRole::ExecutivePlanner,
                    prompt: "hello",
                    segments: None,
                    response_schema: None,
                },
                QoSClass::Realtime,
                CancellationToken::new(),
            )
            .await?;
        assert_eq!(out.text, "recovered");
        assert_eq!(limiter.available_permits(), 1);
        let _ = fail_req.await??;
        let ok_wire = ok_req.await??;
        assert!(ok_wire.body.contains("\"m2\""));
        assert!(ok_wire
            .headers
            .to_ascii_lowercase()
            .contains("x-api-key: wire-test-sentinel"));
        let mut ids = Vec::new();
        while let Ok(event) = traces.try_recv() {
            if let TelemetryEvent::ModelCallTrace {
                logical_id,
                attempt_id,
                usage_details,
                started_at_ms,
                ..
            } = event.as_ref()
            {
                ids.push((
                    *logical_id,
                    *attempt_id,
                    usage_details["http_status"].as_u64(),
                ));
                assert!(*started_at_ms > 0);
            }
        }
        assert_eq!(ids.len(), 2);
        assert_eq!(ids[0].0, ids[1].0);
        assert_ne!(ids[0].1, ids[1].1);
        assert_eq!((ids[0].2, ids[1].2), (Some(429), Some(200)));
        let usage = router.usage_snapshot();
        assert_eq!(
            (usage.total_calls, usage.failed_calls, usage.total_tokens),
            (2, 1, 7)
        );
        assert_eq!((usage.external_tokens, usage.trusted_tokens), (7, 0));
        assert_eq!(usage.by_role["executive_planner"].failed_calls, 1);
        assert_eq!(usage.by_model["m_ok"].provider_id, "p_ok");
        assert_eq!(usage.by_model["m_ok"].tokens, 7);
        assert_eq!(usage.by_model["m_fail"].failed_calls, 1);
        assert_eq!(usage.by_kind["llm"].reported_calls, 1);
        assert_eq!(usage.by_kind["llm"].calls, 2);
        Ok(())
    }

    #[tokio::test]
    async fn lock_free_hot_reload_swaps_route_table() -> Result<(), Box<dyn std::error::Error>> {
        let (ep1, req1) = test_http::json(
            r#"{"choices":[{"index":0,"message":{"content":"first"}}],"usage":{"total_tokens":3}}"#,
        )?;
        let (ep2, req2) = test_http::json(
            r#"{"choices":[{"index":0,"message":{"content":"second"}}],"usage":{"total_tokens":4}}"#,
        )?;
        let mk_routing = |ep: String| ModelRoutingConfig {
            providers: vec![ProviderSpec {
                display_name: None,
                id: "local".into(),
                preset: Some("ollama".into()),
                protocol: None,
                endpoint: Some(format!("{ep}/v1")),
                api_key: None,
                api_key_env: None,
                auth_required: Some(false),
                auth_scheme: None,
                api_version: None,
                timeout_ms: None,
                dialect: None,
                extra_headers: BTreeMap::new(),
            }],
            models: vec![
                ModelSpec {
                    kind: None,
                    display_name: None,
                    request_dimension: None,
                    metadata: None,
                    id: "local_chat".into(),
                    provider: "local".into(),
                    remote_name: "model-v".into(),
                    capabilities: vec![ModelCapability::Text],
                    dimension: None,
                    temperature: None,
                    max_output_tokens: None,
                },
                ModelSpec {
                    kind: None,
                    display_name: None,
                    request_dimension: None,
                    metadata: None,
                    id: "local_emb".into(),
                    provider: "local".into(),
                    remote_name: "emb-v".into(),
                    capabilities: vec![ModelCapability::Embedding],
                    dimension: Some(4),
                    temperature: None,
                    max_output_tokens: None,
                },
            ],
            routes: BTreeMap::from([
                (
                    "language_speaker".into(),
                    TaskRouteSpec {
                        models: vec!["local_chat".into()],
                        fallback_to_offline: false,
                        temperature: None,
                        max_output_tokens: None,
                    },
                ),
                (
                    "memory_embedder".into(),
                    TaskRouteSpec {
                        models: vec!["local_emb".into()],
                        fallback_to_offline: true,
                        temperature: None,
                        max_output_tokens: None,
                    },
                ),
            ]),
        };
        let persona: PersonaManifest =
            toml::from_str(include_str!("../../../config/personas/default.toml"))?;
        let snap1 = RuntimeSnapshot {
            config: test_runtime(mk_routing(ep1))?,
            persona: persona.clone(),
            seeds: SeedLoreFile::default(),
        };
        let (reader, mut writer) = create_state_slot(snap1);
        let limiter = TieredQoSLimiter::new(2, 1, Duration::from_millis(80))?;
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let router = ModelRouter::from_snapshot(
            Client::builder().no_proxy().build()?,
            reader.load(),
            Some(reader.clone()),
            limiter,
            UsageReporter::new(bus),
            false,
            test_fallbacks(4)?,
        )?;

        let out1 = router
            .generate(
                &GeneratorInput {
                    attachments: &[],
                    task: ModelTaskRole::LanguageSpeaker,
                    prompt: "one",
                    segments: None,
                    response_schema: None,
                },
                QoSClass::Realtime,
                CancellationToken::new(),
            )
            .await?;
        assert_eq!(out1.text, "first");
        let _ = req1.await??;

        writer.publish(RuntimeSnapshot {
            config: test_runtime(mk_routing(ep2))?,
            persona,
            seeds: SeedLoreFile::default(),
        });
        let out2 = router
            .generate(
                &GeneratorInput {
                    attachments: &[],
                    task: ModelTaskRole::LanguageSpeaker,
                    prompt: "two",
                    segments: None,
                    response_schema: None,
                },
                QoSClass::Realtime,
                CancellationToken::new(),
            )
            .await?;
        assert_eq!(out2.text, "second");
        let _ = req2.await??;
        Ok(())
    }
}
