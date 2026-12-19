//! Leases issued by the action coordinator and shared by all three facades.

use std::{
    collections::BTreeMap,
    future::{poll_fn, Future},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex, PoisonError,
    },
    task::Poll,
};

use serde_json::Value;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    error::{AccessError, PcsError, SecurityError},
    future::BoxFuture,
    ports::{CortexScope, CorticesPort, EffectorPort, SegmentStream, ToolCallScope, ToolHandler},
    schema::{
        Gear, JudgeInput, JudgeVerdict, ModelTaskRole, PerformativeSegment, QoSClass, SegmentAck,
        ToolOutput, TrackId, TurnEntry,
    },
    security::{ArenaCap, ArenaVerifier, SecurityLabel},
};

/// Input bound once by the coordinator after selecting an action and track.
pub struct ActionGrant {
    pub task_id: Uuid,
    pub arena_cap: ArenaCap,
    pub security_label: SecurityLabel,
    pub gear: Gear,
    pub track: Option<TrackId>,
    pub trigger_seq: u64,
    pub trigger_tail: Arc<[TurnEntry]>,
    pub needs_deep_recall: bool,
    pub cancel_token: CancellationToken,
}

/// Trusted dependencies for issuing the three facades. Plugins receive only
/// the scoped handles built from these dependencies.
#[derive(Clone)]
pub struct ActionServices {
    pub verifier: ArenaVerifier,
    pub cortices: Arc<dyn CorticesPort>,
    pub effector: Option<Arc<dyn EffectorPort>>,
    pub tools: Arc<BTreeMap<String, Arc<dyn ToolHandler>>>,
}

pub struct Boundary {
    lease: Arc<Lease>,
    pub task: Uuid,
    pub version: u64,
    pub committed: u64,
    pub blocked: bool,
    reply: tokio::sync::oneshot::Sender<crate::schema::ActivityState>,
}
impl Boundary {
    pub fn valid(&self, label: &SecurityLabel) -> bool {
        self.lease.check_revision(self.version).is_ok()
            && self.lease.label() == *label
            && self.task == self.lease.task_id
    }
    pub fn acknowledge(self, state: crate::schema::ActivityState) {
        let version = if state.phase == crate::schema::ActivityPhase::Yielding {
            u64::MAX
        } else {
            state.revision
        };
        self.lease.blocked.store(
            state.phase == crate::schema::ActivityPhase::Blocked,
            Ordering::Release,
        );
        self.lease.revision.store(version, Ordering::Release);
        let _ = self.reply.send(state);
    }
}
struct Lease {
    revision: AtomicU64,
    blocked: AtomicBool,
    boundaries: Option<tokio::sync::mpsc::Sender<Boundary>>,
    task_id: Uuid,
    alive: AtomicBool,
    cancel_token: CancellationToken,
    cap: ArenaCap,
    verifier: ArenaVerifier,
    label: Mutex<SecurityLabel>,
}

impl Lease {
    fn check_revision(&self, version: u64) -> Result<(), PcsError> {
        self.check()?;
        if self.revision.load(Ordering::Acquire) != version || version == u64::MAX {
            return Err(self.revoked());
        }
        Ok(())
    }
    fn revoked(&self) -> PcsError {
        AccessError::LeaseRevoked {
            task_id: self.task_id,
        }
        .into()
    }

    fn check(&self) -> Result<(), PcsError> {
        if !self.alive.load(Ordering::Acquire) || self.cancel_token.is_cancelled() {
            return Err(self.revoked());
        }
        Ok(self.verifier.verify(&self.cap)?)
    }

    fn label(&self) -> SecurityLabel {
        self.label
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn record_taint(&self, source: &SecurityLabel) -> Result<SecurityLabel, PcsError> {
        let mut label = self.label.lock().unwrap_or_else(PoisonError::into_inner);
        let combined = label.combine(source);
        if !combined.can_flow_to(self.cap.clearance()) {
            return Err(SecurityError::ConfidentialityFlowBlocked.into());
        }
        *label = combined.clone();
        Ok(combined)
    }

    async fn run<'a, T>(
        &'a self,
        make_call: impl FnOnce() -> BoxFuture<'a, Result<T, PcsError>>,
    ) -> Result<T, PcsError> {
        self.check()?;
        let mut operation = make_call();
        let mut cancelled = std::pin::pin!(self.cancel_token.cancelled());
        poll_fn(|cx| {
            if cancelled.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(self.revoked()));
            }
            if let Err(error) = self.check() {
                return Poll::Ready(Err(error));
            }
            match operation.as_mut().poll(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(result) => Poll::Ready(self.check().and(result)),
            }
        })
        .await
    }
}

/// Own this in the coordinator task frame. Dropping it invalidates every clone.
pub struct ActionLeaseGuard {
    lease: Arc<Lease>,
}

impl Drop for ActionLeaseGuard {
    fn drop(&mut self) {
        self.lease.alive.store(false, Ordering::Release);
        self.lease.cancel_token.cancel();
    }
}

#[derive(Clone)]
pub struct ActionContext {
    pub task_id: Uuid,
    lease: Arc<Lease>,
    cortices: ScopedCorticesFacade,
    effector: ScopedEffectorFacade,
    tools: ScopedToolFacade,
}

impl ActionContext {
    pub fn mint(
        grant: ActionGrant,
        services: &ActionServices,
    ) -> Result<(Self, ActionLeaseGuard), PcsError> {
        Self::mint_inner(grant, services, None)
    }
    pub fn mint_continuous(
        grant: ActionGrant,
        services: &ActionServices,
        tx: tokio::sync::mpsc::Sender<Boundary>,
    ) -> Result<(Self, ActionLeaseGuard), PcsError> {
        Self::mint_inner(grant, services, Some(tx))
    }
    fn mint_inner(
        grant: ActionGrant,
        services: &ActionServices,
        boundaries: Option<tokio::sync::mpsc::Sender<Boundary>>,
    ) -> Result<(Self, ActionLeaseGuard), PcsError> {
        services.verifier.verify(&grant.arena_cap)?;
        let label = grant
            .trigger_tail
            .iter()
            .fold(grant.security_label, |label, turn| {
                label.combine(&turn.label)
            });
        if !label.can_flow_to(grant.arena_cap.clearance()) {
            return Err(SecurityError::ConfidentialityFlowBlocked.into());
        }
        let lease = Arc::new(Lease {
            blocked: AtomicBool::new(false),
            revision: AtomicU64::new(if boundaries.is_some() { 1 } else { 0 }),
            boundaries,
            task_id: grant.task_id,
            alive: AtomicBool::new(true),
            cancel_token: grant.cancel_token.child_token(),
            cap: grant.arena_cap,
            verifier: services.verifier.clone(),
            label: Mutex::new(label),
        });
        lease.check()?;
        let ctx = Self {
            task_id: grant.task_id,
            lease: Arc::clone(&lease),
            cortices: ScopedCorticesFacade {
                lease: Arc::clone(&lease),
                port: Arc::clone(&services.cortices),
                gear: grant.gear,
                trigger_seq: grant.trigger_seq,
                trigger_tail: grant.trigger_tail,
                needs_deep_recall: grant.needs_deep_recall,
            },
            effector: ScopedEffectorFacade {
                lease: Arc::clone(&lease),
                port: services.effector.clone(),
                track: grant.track,
            },
            tools: ScopedToolFacade {
                lease: Arc::clone(&lease),
                tools: Arc::clone(&services.tools),
            },
        };
        Ok((ctx, ActionLeaseGuard { lease }))
    }

    /// Local constant-time gate. No bus, model or task creation per sample.
    pub fn authorize_step(&self, version: u64) -> Result<(), PcsError> {
        self.lease.check_revision(version)?;
        if self.lease.blocked.load(Ordering::Acquire) {
            return Err(self.lease.revoked());
        }
        Ok(())
    }
    /// Validate a receiver immediately before crossing an external boundary.
    /// Return the host clearance, never a transferable capability.
    pub fn authorize_receiver(
        &self,
        version: u64,
        arena: &crate::security::ArenaKey,
        minimum: crate::security::IntegrityLevel,
    ) -> Result<crate::security::ConfidentialityScope, PcsError> {
        self.authorize_step(version)?;
        let label = self.lease.label();
        let cap = &self.lease.cap;
        if cap.key() != arena || label.integrity < minimum || !label.can_flow_to(cap.clearance()) {
            return Err(self.lease.revoked());
        }
        Ok(cap.clearance().clone())
    }

    /// Receipt processing is separate from permission to produce a new effect.
    /// The caller binds the task, generation and exact acknowledged prefix.
    pub fn check_receipt_scope(
        &self,
        arena: &crate::security::ArenaKey,
        minimum: crate::security::IntegrityLevel,
    ) -> Result<(), PcsError> {
        self.lease.check()?;
        let label = self.lease.label();
        if self.lease.cap.key() != arena
            || label.integrity < minimum
            || !label.can_flow_to(self.lease.cap.clearance())
        {
            return Err(self.lease.revoked());
        }
        Ok(())
    }

    /// Only report executed prefixes at semantic boundaries. Uncommitted drafts stay local.
    pub async fn boundary(
        &self,
        version: u64,
        committed: u64,
        blocked: bool,
    ) -> Result<crate::schema::ActivityState, PcsError> {
        self.lease.check_revision(version)?;
        let lease = &self.lease;
        let tx = lease.boundaries.as_ref().ok_or_else(|| lease.revoked())?;
        let (reply, rx) = tokio::sync::oneshot::channel();
        tx.send(Boundary {
            lease: lease.clone(),
            task: self.task_id,
            version,
            committed,
            blocked,
            reply,
        })
        .await
        .map_err(|_| lease.revoked())?;
        let state = rx.await.map_err(|_| lease.revoked())?;
        lease.check()?;
        Ok(state)
    }
    pub fn cortices(&self) -> &ScopedCorticesFacade {
        &self.cortices
    }

    pub fn effector(&self) -> &ScopedEffectorFacade {
        &self.effector
    }

    pub fn tools(&self) -> &ScopedToolFacade {
        &self.tools
    }

    pub fn cancellation_token(&self) -> CancellationToken {
        self.lease.cancel_token.child_token()
    }
}

#[derive(Clone)]
pub struct ScopedCorticesFacade {
    lease: Arc<Lease>,
    port: Arc<dyn CorticesPort>,
    gear: Gear,
    trigger_seq: u64,
    trigger_tail: Arc<[TurnEntry]>,
    needs_deep_recall: bool,
}

impl ScopedCorticesFacade {
    fn origin(&self, label: &SecurityLabel) -> crate::bus::RequestOrigin {
        let wave = crate::bus::RequestOrigin::current()
            .filter(|o| {
                o.task == Some(self.lease.task_id)
                    && o.arena == *self.lease.cap.key()
                    && o.seq == self.trigger_seq
            })
            .and_then(|o| o.wave);
        // Cloned facades share tool taint. Derive provenance at each logical operation,
        // even when the plugin spawned a worker outside the original polling scope.
        crate::bus::RequestOrigin::new(
            self.lease.cap.key(),
            self.trigger_seq,
            label,
            wave,
            Some(self.lease.task_id),
        )
    }
    fn scope<'a>(&'a self, label: &'a SecurityLabel, task: ModelTaskRole) -> CortexScope<'a> {
        CortexScope {
            arena_cap: &self.lease.cap,
            security_label: label,
            gear: self.gear,
            task,
            trigger_seq: self.trigger_seq,
            trigger_tail: &self.trigger_tail,
            offered_actions: &[],
            needs_deep_recall: self.needs_deep_recall,
            cancel_token: self.lease.cancel_token.child_token(),
        }
    }

    pub async fn judge(
        &self,
        input: &JudgeInput<'_>,
        qos: QoSClass,
    ) -> Result<JudgeVerdict, PcsError> {
        self.lease.check()?;
        if input
            .percepts
            .iter()
            .any(|percept| &percept.arena_key != self.lease.cap.key())
        {
            return Err(SecurityError::ConfidentialityFlowBlocked.into());
        }
        let mut label = self.lease.label();
        for source in input
            .frozen_turns
            .iter()
            .map(|turn| &turn.label)
            .chain(input.percepts.iter().map(|percept| &percept.label))
        {
            label = label.combine(source);
        }
        let label = self.lease.record_taint(&label)?;
        self.origin(&label)
            .scope(self.lease.run(|| {
                self.port.judge(
                    self.scope(&label, ModelTaskRole::AttentionJudge),
                    input,
                    qos,
                )
            }))
            .await
    }

    pub async fn speak(
        &self,
        instruction: &str,
        qos: QoSClass,
    ) -> Result<ScopedSegmentStream, PcsError> {
        let label = self.lease.label();
        let stream = self
            .origin(&label)
            .scope(self.lease.run(|| {
                self.port.speak(
                    self.scope(&label, ModelTaskRole::LanguageSpeaker),
                    instruction,
                    qos,
                )
            }))
            .await?;
        Ok(ScopedSegmentStream {
            lease: Arc::clone(&self.lease),
            stream: Some(stream),
        })
    }

    pub async fn plan(
        &self,
        instruction: &str,
        response_schema: &Value,
        qos: QoSClass,
    ) -> Result<Value, PcsError> {
        self.plan_for(
            ModelTaskRole::SkillPlanner,
            instruction,
            response_schema,
            qos,
        )
        .await
    }

    pub async fn plan_for(
        &self,
        task: ModelTaskRole,
        instruction: &str,
        response_schema: &Value,
        qos: QoSClass,
    ) -> Result<Value, PcsError> {
        let label = self.lease.label();
        self.origin(&label)
            .scope(self.lease.run(|| {
                self.port
                    .plan(self.scope(&label, task), instruction, response_schema, qos)
            }))
            .await
            .map(|output| output.value)
    }
}

/// A stream handed to a plugin must continue to enforce its lease on every poll.
pub struct ScopedSegmentStream {
    lease: Arc<Lease>,
    stream: Option<SegmentStream>,
}

impl ScopedSegmentStream {
    pub async fn next(&mut self) -> Result<Option<PerformativeSegment>, PcsError> {
        let result = match self.stream.as_mut() {
            Some(stream) => self.lease.run(|| stream.next()).await,
            None => self.lease.check().map(|()| None),
        };
        if !matches!(result, Ok(Some(_))) {
            self.stream = None;
        }
        result
    }
}

#[derive(Clone)]
pub struct ScopedEffectorFacade {
    lease: Arc<Lease>,
    port: Option<Arc<dyn EffectorPort>>,
    track: Option<TrackId>,
}

impl ScopedEffectorFacade {
    pub async fn deliver_segment(
        &self,
        segment: PerformativeSegment,
    ) -> Result<SegmentAck, PcsError> {
        self.deliver_at(0, segment).await
    }
    pub async fn deliver_at(
        &self,
        version: u64,
        segment: PerformativeSegment,
    ) -> Result<SegmentAck, PcsError> {
        self.lease.check_revision(version)?;
        if self.lease.blocked.load(Ordering::Acquire) {
            return Err(self.lease.revoked());
        }
        let (Some(port), Some(track)) = (&self.port, &self.track) else {
            return Err(AccessError::TargetNotFound("no effector track granted".into()).into());
        };
        // An already admitted operation owns the physical acknowledgement.
        // Cancelling the token blocks future output without masking that receipt.
        port.deliver_segment(
            &self.lease.cap,
            track,
            segment,
            self.lease.cancel_token.child_token(),
        )
        .await
    }
}

#[derive(Clone)]
pub struct ScopedToolFacade {
    lease: Arc<Lease>,
    tools: Arc<BTreeMap<String, Arc<dyn ToolHandler>>>,
}

impl ScopedToolFacade {
    pub async fn invoke(&self, tool_id: &str, args: Value) -> Result<ToolOutput, PcsError> {
        // Continuous controllers cannot silently acquire the discrete tool channel.
        self.lease.check_revision(0)?;
        self.lease.check()?;
        let tool = self
            .tools
            .get(tool_id)
            .ok_or_else(|| AccessError::TargetNotFound(tool_id.into()))?;
        let descriptor = tool.descriptor();
        let label = self.lease.label();
        if label.integrity < descriptor.min_integrity {
            return Err(SecurityError::InsufficientIntegrity {
                caller: label.integrity,
                required: descriptor.min_integrity,
            }
            .into());
        }
        let scope = ToolCallScope {
            arena_key: self.lease.cap.key().clone(),
            caller_label: label,
            target_clearance: self.lease.cap.clearance().clone(),
            cancel_token: self.lease.cancel_token.child_token(),
        };
        let mut output = self.lease.run(|| tool.invoke(args, scope)).await?;
        output.label = self.lease.record_taint(&output.label)?;
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{
        clock::MonoMs,
        ports::SegmentSource,
        schema::ToolDescriptor,
        security::{create_arena_registry, ConfidentialityScope, IntegrityLevel},
    };
    use serde_json::json;
    use std::{future::pending, time::Duration};

    struct TestCortices;

    struct TestStream;

    impl SegmentSource for TestStream {
        fn next(&mut self) -> BoxFuture<'_, Result<Option<PerformativeSegment>, PcsError>> {
            Box::pin(async { Ok(Some(segment())) })
        }
    }

    fn segment() -> PerformativeSegment {
        PerformativeSegment {
            text: "spoken".into(),
            affect_tag: None,
        }
    }

    impl CorticesPort for TestCortices {
        fn judge<'a>(
            &'a self,
            _scope: CortexScope<'a>,
            _input: &'a JudgeInput<'a>,
            _qos: QoSClass,
        ) -> BoxFuture<'a, Result<JudgeVerdict, PcsError>> {
            Box::pin(async {
                Ok(JudgeVerdict {
                    reception: None,
                    affect_impulse: 0,
                    salience: 1.0,
                    gear: Gear::Gear1,
                    gear_confidence: 1.0,
                    needs_deep_recall: false,
                    preferred_action_id: None,
                    action_confidence: 0.0,
                })
            })
        }

        fn speak<'a>(
            &'a self,
            _scope: CortexScope<'a>,
            _instruction: &'a str,
            _qos: QoSClass,
        ) -> BoxFuture<'a, Result<SegmentStream, PcsError>> {
            Box::pin(async { Ok(Box::new(TestStream) as SegmentStream) })
        }

        fn plan<'a>(
            &'a self,
            _scope: CortexScope<'a>,
            instruction: &'a str,
            _schema: &'a Value,
            _qos: QoSClass,
        ) -> BoxFuture<'a, Result<crate::ports::PlanOutput, PcsError>> {
            if instruction == "origin" {
                Box::pin(async move {
                    let observed = crate::bus::RequestOrigin::current()
                        .ok_or_else(|| PcsError::Config("missing provenance".into()))?;
                    assert_eq!(&observed.label, _scope.security_label);
                    assert_eq!(observed.label.integrity, IntegrityLevel::UntrustedExternal);
                    Ok(json!({"id":observed.request,"wave":observed.wave}).into())
                })
            } else if instruction == "pending" {
                Box::pin(pending())
            } else {
                Box::pin(async { Ok(json!({"ok": true}).into()) })
            }
        }
    }

    struct TestEffector;

    impl EffectorPort for TestEffector {
        fn deliver_segment<'a>(
            &'a self,
            cap: &'a ArenaCap,
            track: &'a TrackId,
            _segment: PerformativeSegment,
            _cancel: CancellationToken,
        ) -> BoxFuture<'a, Result<SegmentAck, PcsError>> {
            Box::pin(async move {
                assert_eq!(cap.key().as_ref(), "room");
                assert_eq!(track.as_ref(), "voice");
                Ok(SegmentAck {
                    delivered: true,
                    delivered_mono_ts: MonoMs(1),
                })
            })
        }
    }

    struct TestTool {
        id: &'static str,
        minimum: IntegrityLevel,
    }

    impl ToolHandler for TestTool {
        fn descriptor(&self) -> ToolDescriptor {
            ToolDescriptor {
                tool_id: self.id.into(),
                min_integrity: self.minimum,
                description: "test".into(),
                parameters_schema: json!({}),
            }
        }

        fn invoke(
            &self,
            args: Value,
            scope: ToolCallScope,
        ) -> BoxFuture<'_, Result<ToolOutput, PcsError>> {
            Box::pin(async move {
                assert_eq!(scope.arena_key.as_ref(), "room");
                Ok(ToolOutput {
                    content: args,
                    label: SecurityLabel {
                        integrity: if self.id == "feed" {
                            IntegrityLevel::UntrustedExternal
                        } else {
                            self.minimum
                        },
                        confidentiality: ConfidentialityScope::Public,
                    },
                })
            })
        }
    }

    fn setup() -> Result<(ActionGrant, ActionServices), PcsError> {
        let (registrar, verifier) = create_arena_registry();
        let arena_cap = registrar.mint_or_rotate("room".into(), ConfidentialityScope::Public)?;
        let mut tools: BTreeMap<String, Arc<dyn ToolHandler>> = BTreeMap::new();
        tools.insert(
            "feed".into(),
            Arc::new(TestTool {
                id: "feed",
                minimum: IntegrityLevel::UntrustedExternal,
            }),
        );
        tools.insert(
            "write".into(),
            Arc::new(TestTool {
                id: "write",
                minimum: IntegrityLevel::TrustedPeer,
            }),
        );
        Ok((
            ActionGrant {
                task_id: Uuid::nil(),
                arena_cap,
                security_label: SecurityLabel {
                    integrity: IntegrityLevel::PrincipalVerified,
                    confidentiality: ConfidentialityScope::Public,
                },
                gear: Gear::Gear2,
                track: Some("voice".into()),
                trigger_seq: 0,
                trigger_tail: Arc::from([]),
                needs_deep_recall: false,
                cancel_token: CancellationToken::new(),
            },
            ActionServices {
                verifier,
                cortices: Arc::new(TestCortices),
                effector: Some(Arc::new(TestEffector)),
                tools: Arc::new(tools),
            },
        ))
    }

    fn is_revoked<T>(result: Result<T, PcsError>) -> bool {
        matches!(result, Err(PcsError::Access(AccessError::LeaseRevoked { task_id })) if task_id == Uuid::nil())
    }

    #[tokio::test(start_paused = true)]
    async fn test_action_lease_guard_revokes_all_cloned_facades_on_drop(
    ) -> Result<(), Box<dyn std::error::Error>> {
        fn static_send_sync<T: Clone + Send + Sync + 'static>() {}
        static_send_sync::<ActionContext>();
        static_send_sync::<ScopedCorticesFacade>();
        static_send_sync::<ScopedEffectorFacade>();
        static_send_sync::<ScopedToolFacade>();

        for cancel_from_parent in [false, true] {
            let (grant, services) = setup()?;
            let parent = grant.cancel_token.clone();
            let (ctx, guard) = ActionContext::mint(grant, &services)?;
            let retained = ctx.clone();
            let cortices = retained.cortices().clone();
            let effector = retained.effector().clone();
            let tools = retained.tools().clone();
            assert!(effector.deliver_segment(segment()).await?.delivered);
            assert_eq!(tools.invoke("write", json!(42)).await?.content, json!(42));
            let mut stream = cortices.speak("hello", QoSClass::Realtime).await?;
            assert!(stream.next().await?.is_some());
            assert_eq!(
                cortices
                    .plan("plan", &Value::Null, QoSClass::Realtime)
                    .await?,
                json!({"ok":true})
            );
            let in_flight = cortices.plan("pending", &Value::Null, QoSClass::Realtime);
            let mut in_flight = std::pin::pin!(in_flight);
            assert!(tokio::time::timeout(Duration::ZERO, &mut in_flight)
                .await
                .is_err());

            let mut guard = Some(guard);
            if cancel_from_parent {
                parent.cancel();
            } else {
                drop(guard.take());
            }
            assert!(is_revoked(
                tokio::time::timeout(Duration::from_millis(1), in_flight).await?
            ));
            assert!(is_revoked(
                cortices
                    .plan("plan", &Value::Null, QoSClass::Realtime)
                    .await
            ));
            assert!(is_revoked(effector.deliver_segment(segment()).await));
            assert!(is_revoked(tools.invoke("write", Value::Null).await));
            assert!(is_revoked(stream.next().await));
            assert!(ctx.cancellation_token().is_cancelled());
        }
        Ok(())
    }

    #[tokio::test]
    async fn cloned_tools_inherit_taint_and_cannot_regain_integrity() -> Result<(), PcsError> {
        let (grant, services) = setup()?;
        let (ctx, _guard) = ActionContext::mint(grant, &services)?;
        let captured = ctx.tools().clone();
        let before = ctx.cortices().clone();
        let wave = Uuid::now_v7();
        let outer = crate::bus::RequestOrigin::new(
            ctx.lease.cap.key(),
            0,
            &ctx.lease.label(),
            Some(wave),
            Some(ctx.task_id),
        );
        let output = ctx.tools().invoke("feed", Value::Null).await?;
        assert_eq!(output.label.integrity, IntegrityLevel::UntrustedExternal);
        let a = outer
            .scope(before.plan("origin", &Value::Null, QoSClass::Realtime))
            .await?;
        let b = outer
            .scope(before.plan("origin", &Value::Null, QoSClass::Realtime))
            .await?;
        assert_eq!(a["wave"], json!(wave));
        assert_ne!(a["id"], b["id"]);
        assert!(crate::bus::RequestOrigin::current().is_none());
        assert!(matches!(
            captured.invoke("write", Value::Null).await,
            Err(PcsError::Security(SecurityError::InsufficientIntegrity {
                caller: IntegrityLevel::UntrustedExternal,
                required: IntegrityLevel::TrustedPeer,
            }))
        ));
        Ok(())
    }
}
