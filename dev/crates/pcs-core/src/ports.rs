//! Object-safe boundaries implemented by the independent workspace crates.

use std::{sync::Arc, time::Duration};

use serde_json::Value;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    action_ctx::ActionContext,
    bus::{PerceptRouter, TrackInterruptRegistry},
    clock::UnixMs,
    error::PcsError,
    future::BoxFuture,
    schema::{
        ActionDescriptor, ActionEnvelope, ActionExecutionReport, ArenaTrackView, Disclosure,
        DisclosureSource, Entity, EntityId, Gear, JudgeInput, JudgeVerdict, ModelTaskRole,
        PerformativeSegment, QoSClass, RecallBundle, RecallQuery, RecalledEpisode, SegmentAck,
        ToolDescriptor, ToolOutput, TrackId, TurnEntry,
    },
    security::{ArenaCap, ArenaKey, ArenaRegistrar, ConfidentialityScope, SecurityLabel},
};

pub trait JudgePort: Send + Sync + 'static {
    fn evaluate<'a>(
        &'a self,
        task: ModelTaskRole,
        input: &'a JudgeInput<'a>,
        qos: QoSClass,
    ) -> BoxFuture<'a, Result<JudgeVerdict, PcsError>>;
}

#[derive(Debug, Clone, Copy)]
pub struct PromptSegments<'a> {
    pub persona: &'a str,
    pub frozen_turns: &'a str,
    pub ephemeral_tail: &'a str,
}

pub struct GeneratorInput<'a> {
    pub attachments: &'a [crate::schema::MediaRef],
    pub task: ModelTaskRole,
    pub prompt: &'a str,
    pub segments: Option<PromptSegments<'a>>,
    pub response_schema: Option<&'a Value>,
}

#[derive(Debug, Clone)]
pub struct GenerationOutput {
    pub text: String,
    pub usage_tokens: u64,
}

/// An owned stream can retain the driver's cancellation and request permit
/// until exhaustion or drop.
pub trait SegmentSource: Send + 'static {
    #[allow(clippy::needless_lifetimes)]
    fn next<'a>(&'a mut self) -> BoxFuture<'a, Result<Option<PerformativeSegment>, PcsError>>;
}

pub type SegmentStream = Box<dyn SegmentSource>;

pub trait GeneratorPort: Send + Sync + 'static {
    fn generate<'a>(
        &'a self,
        input: &'a GeneratorInput<'a>,
        qos: QoSClass,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GenerationOutput, PcsError>>;

    fn stream<'a>(
        &'a self,
        input: &'a GeneratorInput<'a>,
        qos: QoSClass,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<SegmentStream, PcsError>>;
}

/// Installed by the host at the provider boundary. Resolve only references from
/// the already security-projected input; codecs and wire encodings belong to providers.
pub struct ResolvedMedia {
    pub reference: crate::schema::MediaRef,
    pub bytes: Vec<u8>,
}

pub trait MediaResolver: Send + Sync {
    fn resolve(
        &self,
        refs: Vec<crate::schema::MediaRef>,
    ) -> BoxFuture<'_, Result<Vec<ResolvedMedia>, PcsError>>;
}

/// Adapters submit owned uploads only after the arena's access check.
pub trait MediaIngress: Send + Sync {
    fn save(
        &self,
        uploads: Vec<crate::schema::MediaUpload>,
    ) -> BoxFuture<'_, Result<Vec<crate::schema::MediaRef>, PcsError>>;
    fn discard<'a>(&'a self, refs: &'a [crate::schema::MediaRef]) -> BoxFuture<'a, ()>;
}

pub trait EmbeddingPort: Send + Sync + 'static {
    fn embed_media<'a>(
        &'a self,
        text: &'a str,
        attachments: &'a [crate::schema::MediaRef],
        qos: QoSClass,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Vec<f32>, PcsError>> {
        if attachments.is_empty() {
            self.embed(text, qos, cancel)
        } else {
            Box::pin(async {
                Err(PcsError::Inference {
                    message: "embedder does not support media input".into(),
                    retriable: false,
                })
            })
        }
    }

    fn embed<'a>(
        &'a self,
        text: &'a str,
        qos: QoSClass,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Vec<f32>, PcsError>>;
}

/// An exact local observation. The reference itself grants no authority.
pub struct SourcePage {
    pub text: String,
    pub next: Option<String>,
}

pub trait MemoryQueryPort: Send + Sync + 'static {
    /// Only an active, already consumed prefix, never a plugin claim or draft.
    fn delivered_prefixes(
        &self,
        _arena: &ArenaKey,
        _label: &SecurityLabel,
        _through: u64,
    ) -> Vec<String> {
        Vec::new()
    }

    /// Opt in only if the original scope, sequence and invalidation can be checked.
    fn source_page(
        &self,
        _arena: &ArenaKey,
        _label: &SecurityLabel,
        _through: u64,
        _reference: &str,
    ) -> Option<SourcePage> {
        None
    }

    fn recall_bundle<'a>(
        &'a self,
        query: &'a RecallQuery<'a>,
    ) -> BoxFuture<'a, Result<RecallBundle, PcsError>> {
        Box::pin(async move {
            Ok(RecallBundle {
                episodes: self.recall_l1(query).await?,
                activated_entities: Vec::new(),
            })
        })
    }

    fn recall_l1<'a>(
        &'a self,
        query: &'a RecallQuery<'a>,
    ) -> BoxFuture<'a, Result<Vec<RecalledEpisode>, PcsError>>;

    fn wait_for_arena_seq<'a>(
        &'a self,
        arena: &'a ArenaKey,
        target_seq: u64,
        timeout: Duration,
    ) -> BoxFuture<'a, bool>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EpisodeSource {
    DirectObserved,
    ToolVerified,
    SocialHearsay,
    SelfInferred,
}

/// Durable episode input, shared by the orchestrator and storage implementations.
#[derive(Debug, Clone)]
pub struct LongTermEpisode {
    pub attachments: Vec<crate::schema::MediaRef>,
    pub episode_id: Uuid,
    pub arena_key: ArenaKey,
    pub label: SecurityLabel,
    pub source: EpisodeSource,
    pub confidence: f64,
    pub base_salience: f64,
    pub content: String,
    pub embedding: Option<Vec<f32>>,
    pub created_unix_ms: UnixMs,
    pub valid_from_unix_ms: UnixMs,
    pub entity_ids: Vec<EntityId>,
    pub disclosure: Disclosure,
    pub disclosure_source: DisclosureSource,
}

#[allow(clippy::needless_lifetimes)] // Use the uniform Port lifetime in all async signatures.
pub trait LongTermMemoryProvider: Send + Sync + 'static {
    /// A provider without an invalidation index cannot certify archived material.
    fn source_current(&self, _arena: &ArenaKey, _label: &SecurityLabel, _since: UnixMs) -> bool {
        false
    }

    /// Candidate search for write-time conflict detection. Never promote a disclosed
    /// copy to an original. Providers that track accesses should override this
    /// compatibility fallback to avoid rehearsing records during maintenance.
    fn conflict_candidates<'a>(
        &'a self,
        query: &'a RecallQuery<'a>,
    ) -> BoxFuture<'a, Result<Vec<RecalledEpisode>, PcsError>> {
        Box::pin(async move {
            self.recall(&RecallQuery {
                mode: crate::schema::RecallMode::Strict,
                ..*query
            })
            .await
        })
    }

    fn recall_bundle<'a>(
        &'a self,
        query: &'a RecallQuery<'a>,
    ) -> BoxFuture<'a, Result<RecallBundle, PcsError>> {
        Box::pin(async move {
            Ok(RecallBundle {
                episodes: self.recall(query).await?,
                activated_entities: Vec::new(),
            })
        })
    }

    fn recall<'a>(
        &'a self,
        query: &'a RecallQuery<'a>,
    ) -> BoxFuture<'a, Result<Vec<RecalledEpisode>, PcsError>>;

    fn store_episode<'a>(&'a self, episode: LongTermEpisode)
        -> BoxFuture<'a, Result<(), PcsError>>;

    fn invalidate_episode<'a>(
        &'a self,
        episode_id: Uuid,
        invalidated_at: UnixMs,
    ) -> BoxFuture<'a, Result<(), PcsError>>;

    /// Volatile providers can omit durable windows. SQLite persists the latest
    /// bounded window on its single writer before acknowledging this operation.
    fn save_arena_checkpoint<'a>(
        &'a self,
        _arena: &'a ArenaKey,
        _seq: u64,
        _turns: &'a [TurnEntry],
        _at: UnixMs,
    ) -> BoxFuture<'a, Result<(), PcsError>> {
        Box::pin(async { Ok(()) })
    }

    fn upsert_entity<'a>(&'a self, entity: Entity) -> BoxFuture<'a, Result<(), PcsError>>;
}

pub trait EffectorPort: Send + Sync + 'static {
    /// Honor cancellation before starting a physical effect. Once a segment has
    /// been delivered, return its acknowledgement even if cancellation arrives.
    fn deliver_segment<'a>(
        &'a self,
        cap: &'a ArenaCap,
        track: &'a TrackId,
        segment: PerformativeSegment,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<SegmentAck, PcsError>>;
}

#[derive(Clone)]
pub struct ToolCallScope {
    pub arena_key: ArenaKey,
    pub caller_label: SecurityLabel,
    pub target_clearance: ConfidentialityScope,
    pub cancel_token: CancellationToken,
}

pub trait ToolHandler: Send + Sync + 'static {
    fn descriptor(&self) -> ToolDescriptor;

    #[allow(clippy::needless_lifetimes)] // Uniform async member signature in the port contract.
    fn invoke<'a>(
        &'a self,
        args: Value,
        scope: ToolCallScope,
    ) -> BoxFuture<'a, Result<ToolOutput, PcsError>>;
}

/// The already authorized scope for a shared cortex invocation.
pub struct CortexScope<'a> {
    pub arena_cap: &'a ArenaCap,
    pub security_label: &'a SecurityLabel,
    pub gear: Gear,
    pub task: ModelTaskRole,
    pub trigger_seq: u64,
    pub trigger_tail: &'a [TurnEntry],
    /// Exact presentation used for this executive schema. May contain
    /// request-local names. Empty for every other role. Never an authority.
    pub offered_actions: &'a [ActionDescriptor],
    pub needs_deep_recall: bool,
    pub cancel_token: CancellationToken,
}

/// Host-validated provenance travels outside model-authored JSON.
pub struct PlanOutput {
    pub value: Value,
    pub identity: Option<crate::agency::IdentityEvidence>,
}

impl From<Value> for PlanOutput {
    fn from(value: Value) -> Self {
        Self {
            value,
            identity: None,
        }
    }
}

/// Cognitive services used by the lease facade, distinct from raw model drivers.
pub trait CorticesPort: Send + Sync + 'static {
    fn judge<'a>(
        &'a self,
        scope: CortexScope<'a>,
        input: &'a JudgeInput<'a>,
        qos: QoSClass,
    ) -> BoxFuture<'a, Result<JudgeVerdict, PcsError>>;

    fn speak<'a>(
        &'a self,
        scope: CortexScope<'a>,
        instruction: &'a str,
        qos: QoSClass,
    ) -> BoxFuture<'a, Result<SegmentStream, PcsError>>;

    fn plan<'a>(
        &'a self,
        scope: CortexScope<'a>,
        instruction: &'a str,
        response_schema: &'a Value,
        qos: QoSClass,
    ) -> BoxFuture<'a, Result<crate::ports::PlanOutput, PcsError>>;
}

pub trait CapabilityPlugin: Send + Sync + 'static {
    /// Only trusted code can attest continuity or equivalence of a method.
    fn method(&self) -> Option<crate::practice::Method> {
        None
    }

    /// Reject malformed invocations before Started. The actual handler must
    /// still validate the call against current permissions at the point of use.
    fn accepts_arguments(&self, _args: &serde_json::Value) -> bool {
        true
    }

    /// Assigned by the trusted host bridge after matching package and operator grants.
    /// Process code never supplies a catalog or a track at dispatch.
    fn assigned_resource(&self) -> Option<&str> {
        None
    }

    /// Opt in only if execute observes revision boundaries and the scoped lease.
    fn continuous(&self) -> bool {
        false
    }
    fn plugin_id(&self) -> &str;
    fn available_actions(&self, active_arenas: &[ArenaTrackView]) -> Vec<ActionDescriptor>;

    #[allow(clippy::needless_lifetimes)]
    fn execute<'a>(
        &'a self,
        envelope: ActionEnvelope,
        ctx: ActionContext,
    ) -> BoxFuture<'a, Result<ActionExecutionReport, PcsError>>;
}

/// Host-only context given to world adapters at the trusted entry point.
#[derive(Clone)]
pub struct AdapterHostContext {
    pub arena_registrar: Arc<ArenaRegistrar>,
    pub percept_router: PerceptRouter,
    pub track_interrupts: TrackInterruptRegistry,
}

pub trait WorldAdapter: Send + Sync + 'static {
    fn adapter_id(&self) -> &str;

    #[allow(clippy::needless_lifetimes)]
    fn run<'a>(
        &'a self,
        host: AdapterHostContext,
        shutdown: CancellationToken,
    ) -> BoxFuture<'a, Result<(), PcsError>>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        error::{AccessError, BusError, SecurityError},
        security::{create_arena_registry, ConfidentialityScope},
    };

    #[test]
    fn test_all_ports_dyn_object_safe_and_arena_mint_isolation() -> Result<(), PcsError> {
        fn send_sync_static<T: Send + Sync + 'static>() {}
        macro_rules! assert_port {
            ($port:ident) => {{
                fn _assert_dyn_safe(_: &dyn $port) {}
                let _: fn(&dyn $port) = _assert_dyn_safe;
                send_sync_static::<Arc<dyn $port>>();
            }};
        }
        assert_port!(JudgePort);
        assert_port!(GeneratorPort);
        assert_port!(EmbeddingPort);
        assert_port!(MemoryQueryPort);
        assert_port!(LongTermMemoryProvider);
        assert_port!(EffectorPort);
        assert_port!(ToolHandler);
        assert_port!(CorticesPort);
        assert_port!(CapabilityPlugin);
        assert_port!(WorldAdapter);
        fn _assert_dyn_safe(_: &dyn SegmentSource) {}
        let _: fn(&dyn SegmentSource) = _assert_dyn_safe;
        send_sync_static::<PcsError>();
        send_sync_static::<SecurityError>();
        send_sync_static::<AccessError>();
        send_sync_static::<BusError>();

        fn assert_poll_send<T: Send>(_: T) {}
        fn assert_boxed_send(f: BoxFuture<'_, ()>) {
            assert_poll_send(f);
        }
        assert_boxed_send(Box::pin(async {}));

        let (host, verifier) = create_arena_registry();
        let (foreign, _) = create_arena_registry();
        let key = ArenaKey::from("same-key");
        let scope = ConfidentialityScope::ArenaScoped(key.clone());
        let issued = host.mint_or_rotate(key.clone(), scope.clone())?;
        let foreign = foreign.mint_or_rotate(key, scope)?;
        verifier.verify(&issued)?;
        assert!(matches!(
            verifier.verify(&foreign),
            Err(SecurityError::InvalidArenaCap { .. })
        ));
        Ok(())
    }
}
