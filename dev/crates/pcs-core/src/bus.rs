//! Synchronous interrupt and intake paths, reliable control and lossy telemetry.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    num::NonZeroUsize,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use serde::Serialize;
use tokio::sync::{broadcast, Notify};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    clock::MonoMs,
    error::{AccessError, BusError, PcsError, SecurityError},
    schema::{
        ActionExecutionReport, ActionId, CognitiveModulators, ConsciousWave, Gear, Percept,
        PerceptOriginClass, ProviderProtocol, QoSClass, RootDrives, StampedPercept, TrackId,
        VerifiedOutcome,
    },
    security::{
        ArenaCap, ArenaKey, ArenaVerifier, ConfidentialityScope, IntegrityLevel, SecurityLabel,
    },
};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Poll-scoped causality. Independent of Tokio's runtime feature. Never inherited
/// by spawned workers unless explicitly carried to their entry point.
#[derive(Clone)]
pub struct RequestOrigin {
    pub arena: ArenaKey,
    pub seq: u64,
    pub label: SecurityLabel,
    pub wave: Option<Uuid>,
    pub task: Option<Uuid>,
    pub request: Uuid,
    pub charged: Arc<std::sync::Once>,
}
thread_local! {
    static ORIGIN:std::cell::RefCell<Option<RequestOrigin>>=const {std::cell::RefCell::new(None)};
}
impl RequestOrigin {
    pub fn new(
        arena: &ArenaKey,
        seq: u64,
        label: &SecurityLabel,
        wave: Option<Uuid>,
        task: Option<Uuid>,
    ) -> Self {
        Self {
            arena: arena.clone(),
            seq,
            label: label.clone(),
            wave,
            task,
            request: Uuid::now_v7(),
            charged: Arc::new(std::sync::Once::new()),
        }
    }
    pub fn current() -> Option<Self> {
        ORIGIN.with(|v| v.borrow().clone())
    }
    pub async fn scope<F: std::future::Future>(&self, future: F) -> F::Output {
        struct Restore(Option<RequestOrigin>);
        impl Drop for Restore {
            fn drop(&mut self) {
                ORIGIN.with(|v| v.replace(self.0.take()));
            }
        }
        let mut future = std::pin::pin!(future);
        std::future::poll_fn(|cx| {
            let _restore = Restore(ORIGIN.with(|v| v.replace(Some(self.clone()))));
            future.as_mut().poll(cx)
        })
        .await
    }
}
type TrackKey = (ArenaKey, TrackId);
type ActiveTracks = HashMap<TrackKey, Arc<ActiveTrackSlot>>;

struct ActiveTrackSlot {
    cap: ArenaCap,
    min_interrupt_integrity: IntegrityLevel,
    cancel_token: CancellationToken,
}

#[derive(Clone)]
pub struct TrackInterruptRegistry {
    verifier: ArenaVerifier,
    active: Arc<Mutex<ActiveTracks>>,
}

/// Unregisters this specific incarnation of a track when its owner exits.
pub struct TrackRegistration {
    key: TrackKey,
    slot: Arc<ActiveTrackSlot>,
    active: Arc<Mutex<ActiveTracks>>,
}

impl Drop for TrackRegistration {
    fn drop(&mut self) {
        let mut active = lock(&self.active);
        if active
            .get(&self.key)
            .is_some_and(|slot| Arc::ptr_eq(slot, &self.slot))
        {
            active.remove(&self.key);
        }
    }
}

impl TrackInterruptRegistry {
    pub fn new(verifier: ArenaVerifier) -> Self {
        Self {
            verifier,
            active: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn register(
        &self,
        cap: &ArenaCap,
        track: TrackId,
        min_interrupt_integrity: IntegrityLevel,
        cancel_token: CancellationToken,
    ) -> Result<TrackRegistration, PcsError> {
        self.verifier.verify(cap)?;
        let key = (cap.key().clone(), track);
        let mut active = lock(&self.active);
        if active.contains_key(&key) {
            return Err(PcsError::Cancelled(format!(
                "track {} is already active",
                key.1
            )));
        }
        let slot = Arc::new(ActiveTrackSlot {
            cap: cap.clone(),
            min_interrupt_integrity,
            cancel_token,
        });
        active.insert(key.clone(), Arc::clone(&slot));
        Ok(TrackRegistration {
            key,
            slot,
            active: Arc::clone(&self.active),
        })
    }

    pub fn interrupt(
        &self,
        cap: &ArenaCap,
        track: &TrackId,
        caller_integrity: IntegrityLevel,
    ) -> Result<(), PcsError> {
        self.verifier.verify(cap)?;
        let key = (cap.key().clone(), track.clone());
        let slot = lock(&self.active)
            .get(&key)
            .cloned()
            .filter(|slot| &slot.cap == cap)
            .ok_or_else(|| AccessError::TargetNotFound(track.to_string()))?;
        if caller_integrity < slot.min_interrupt_integrity {
            return Err(SecurityError::InsufficientIntegrity {
                caller: caller_integrity,
                required: slot.min_interrupt_integrity,
            }
            .into());
        }
        slot.cancel_token.cancel();
        Ok(())
    }
}

pub const MAILBOX_HIGH_WATER: usize = 4_096;
pub const MAILBOX_HARD_CAP: usize = 65_536;

#[derive(Debug, Clone)]
pub enum TaskLifecycle {
    Started {
        task_id: Uuid,
    },
    Finished {
        task_id: Uuid,
        report: ActionExecutionReport,
    },
    Cancelled {
        task_id: Uuid,
    },
    Failed {
        task_id: Uuid,
        reason: String,
    },
}

/// Token usage grouped by the trust level charged for its originating work.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetabolicUsage {
    pub trusted_cost: u64,
    pub external_cost: u64,
}

impl MetabolicUsage {
    pub fn from_tokens(integrity: IntegrityLevel, tokens: u64) -> Self {
        match integrity {
            IntegrityLevel::UntrustedExternal => Self {
                external_cost: tokens,
                ..Self::default()
            },
            _ => Self {
                trusted_cost: tokens,
                ..Self::default()
            },
        }
    }

    fn merge(&mut self, next: Self) {
        self.trusted_cost = self.trusted_cost.saturating_add(next.trusted_cost);
        self.external_cost = self.external_cost.saturating_add(next.external_cost);
    }
}

#[derive(Debug, Clone)]
pub enum ControlEvent {
    ConsciousBroadcast(ConsciousWave),
    TaskLifecycle(TaskLifecycle),
    OutcomeVerified(VerifiedOutcome),
    /// Only an acknowledged local effector can produce this event. No wire mapping.
    Consumed {
        task_id: Uuid,
        index: usize,
        text: String,
    },
    PrefixVerified {
        task_id: Uuid,
        arena: ArenaKey,
        label: SecurityLabel,
        trigger_seq: u64,
        index: usize,
        text: String,
    },
    /// Trusted host side only, never deserialized from an external percept.
    GoalEvidence(crate::schema::GoalEvidence),
    Feedback(crate::feedback::Feedback),
    Revise(crate::schema::Revision),
    CognitiveWork {
        units: MetabolicUsage,
        scale: f64,
    },
    MetabolicUsage(MetabolicUsage),
    SystemReloaded {
        version: u64,
    },
}

impl ControlEvent {
    fn is_causal(&self) -> bool {
        matches!(
            self,
            Self::CognitiveWork { .. }
                | Self::Revise(_)
                | Self::GoalEvidence(_)
                | Self::Feedback(_)
                | Self::ConsciousBroadcast(_)
                | Self::TaskLifecycle(_)
                | Self::Consumed { .. }
                | Self::PrefixVerified { .. }
                | Self::OutcomeVerified(_)
        )
    }
}

#[derive(Debug, Clone, Serialize)]
pub enum TelemetryEvent {
    /// Structural identifiers only. Never attach a reflection or prompt here.
    AgencyDecision(crate::agency::Decision),
    /// Published only after the single writer accepts an evidence revision.
    GoalEvidenceApplied {
        arena_key: ArenaKey,
        concern_id: Option<Uuid>,
        goal_id: Uuid,
        goal_revision: u64,
        status: crate::schema::GoalStatus,
        task_id: Option<Uuid>,
        evidence_id: Uuid,
        result: crate::schema::GoalChange,
    },
    SpeechSegmentDelivered {
        arena_key: ArenaKey,
        task_id: Uuid,
        arena_seq: u64,
        segment_index: usize,
        text: String,
        confidentiality: ConfidentialityScope,
    },
    SubscriberHighWater {
        subscriber: &'static str,
        queued: usize,
    },
    SubscriberOverloaded {
        subscriber: &'static str,
        cap: usize,
    },
    PerceptStamped {
        arena_key: ArenaKey,
        arena_seq: u64,
        origin_class: PerceptOriginClass,
        integrity: IntegrityLevel,
        confidentiality: ConfidentialityScope,
    },
    AttentionAssessed {
        arena_key: ArenaKey,
        trigger_seq: u64,
        salience: f64,
        gear: Gear,
        gear_confidence: f64,
        action_confidence: f64,
        needs_deep_recall: bool,
        passed: bool,
        confidentiality: ConfidentialityScope,
    },
    ConsciousWaveBroadcast {
        wave_id: Uuid,
        arena_key: ArenaKey,
        gear: Gear,
        trigger_seq: u64,
        action_ids: Vec<ActionId>,
        integrity: IntegrityLevel,
        confidentiality: ConfidentialityScope,
    },
    TaskStateChanged {
        wave_id: Uuid,
        task_id: Uuid,
        arena_key: ArenaKey,
        action_id: ActionId,
        track_id: Option<TrackId>,
        phase: TelemetryTaskPhase,
        duration_ms: Option<u64>,
        confidentiality: ConfidentialityScope,
    },
    OutcomeVerified {
        wave_id: Uuid,
        task_id: Uuid,
        arena_key: ArenaKey,
        succeeded: bool,
        interrupted: bool,
        delivered_chars: usize,
        summary_preview: Option<String>,
        confidentiality: ConfidentialityScope,
    },
    PlanningMemory {
        arena_key: ArenaKey,
        trigger_seq: u64,
        wave_id: Uuid,
        logical_id: Uuid,
        recalled: Vec<Uuid>,
        compiled: Vec<Uuid>,
        pointers: Vec<Uuid>,
        confidentiality: ConfidentialityScope,
    },
    /// Never authoritative. Host supplied identity, plugin supplied quantity.
    PluginUsage {
        task_id: Uuid,
        wave_id: Option<Uuid>,
        arena_key: ArenaKey,
        instance: String,
        provider_id: Option<String>,
        model_id: Option<String>,
        units: u64,
        audio_ms: bool,
        offline: bool,
    },
    ModelCallTrace {
        attempt_id: Uuid,
        started_at_ms: u64,
        usage_details: serde_json::Value,
        logical_id: Uuid,
        arena_key: Option<ArenaKey>,
        trigger_seq: Option<u64>,
        task_id: Option<Uuid>,
        model_kind: Option<crate::schema::ModelKind>,
        wave_id: Option<Uuid>,
        task_role: String,
        provider_id: Option<String>,
        model_id: Option<String>,
        protocol: ProviderProtocol,
        qos: QoSClass,
        fallback_index: usize,
        latency_ms: u64,
        usage_tokens: Option<u64>,
        ok: bool,
    },
    MindTick {
        root_drives: RootDrives,
        modulators: CognitiveModulators,
        updated_mono_ms: MonoMs,
        dmn_triggered: bool,
    },
    SystemReloaded {
        version: u64,
    },
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TelemetryTaskPhase {
    Started,
    Finished,
    Cancelled,
    Failed,
}

pub const TELEMETRY_CAPACITY: usize = 512;

#[derive(Clone)]
pub struct TelemetryBroadcast {
    sender: broadcast::Sender<Arc<TelemetryEvent>>,
    stamped: broadcast::Sender<Arc<StampedTelemetry>>,
    run_id: Uuid,
    clock: Arc<dyn crate::clock::TimeSource>,
}
/// Captured at publication, independent of consumer backlog or reconnects.
pub struct StampedTelemetry {
    pub event: Arc<TelemetryEvent>,
    pub event_id: Uuid,
    pub run_id: Uuid,
    pub at_ms: i64,
}

impl TelemetryBroadcast {
    pub fn new() -> Self {
        Self::on_clock(Arc::new(crate::clock::TokioWallClock::new()))
    }
    pub fn on_clock(clock: Arc<dyn crate::clock::TimeSource>) -> Self {
        let (sender, _) = broadcast::channel(TELEMETRY_CAPACITY);
        let (stamped, _) = broadcast::channel(TELEMETRY_CAPACITY);
        Self {
            sender,
            stamped,
            run_id: Uuid::new_v4(),
            clock,
        }
    }
    pub fn stamped(&self) -> broadcast::Receiver<Arc<StampedTelemetry>> {
        self.stamped.subscribe()
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Arc<TelemetryEvent>> {
        self.sender.subscribe()
    }

    pub fn publish(&self, event: TelemetryEvent) {
        let event = Arc::new(event);
        if self.stamped.receiver_count() > 0 {
            let _ = self.stamped.send(Arc::new(StampedTelemetry {
                event: event.clone(),
                event_id: Uuid::new_v4(),
                run_id: self.run_id,
                at_ms: self.clock.unix_now().0,
            }));
        }
        let _ = self.sender.send(event);
    }
}

impl Default for TelemetryBroadcast {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone, Copy, Default)]
enum DeliveryLane {
    #[default]
    Causal,
    Usage,
    Reload,
}

#[derive(Default)]
struct MailboxState {
    causal: VecDeque<Arc<ControlEvent>>,
    usage: Option<MetabolicUsage>,
    reloaded: Option<u64>,
    next_lane: DeliveryLane,
    closed: bool,
}

impl MailboxState {
    fn pop(&mut self) -> Option<Arc<ControlEvent>> {
        // No extra queues. Visit the two single-value folds between causal dequeues
        // so that sustained causal traffic cannot starve usage or reload notices.
        for _ in 0..3 {
            let (event, next) = match self.next_lane {
                DeliveryLane::Causal => (self.causal.pop_front(), DeliveryLane::Usage),
                DeliveryLane::Usage => (
                    self.usage
                        .take()
                        .map(|usage| Arc::new(ControlEvent::MetabolicUsage(usage))),
                    DeliveryLane::Reload,
                ),
                DeliveryLane::Reload => (
                    self.reloaded
                        .take()
                        .map(|version| Arc::new(ControlEvent::SystemReloaded { version })),
                    DeliveryLane::Causal,
                ),
            };
            self.next_lane = next;
            if event.is_some() {
                return event;
            }
        }
        None
    }
}

pub struct SubscriberMailbox {
    state: Mutex<MailboxState>,
    ready: Notify,
}

impl SubscriberMailbox {
    fn new() -> Self {
        Self {
            state: Mutex::new(MailboxState::default()),
            ready: Notify::new(),
        }
    }

    fn close(&self) {
        lock(&self.state).closed = true;
        self.ready.notify_waiters();
    }

    fn queued(&self) -> usize {
        lock(&self.state).causal.len()
    }

    fn push(&self, event: &Arc<ControlEvent>) -> bool {
        let high_water = {
            let mut state = lock(&self.state);
            match event.as_ref() {
                ControlEvent::MetabolicUsage(usage) => {
                    state
                        .usage
                        .get_or_insert_with(MetabolicUsage::default)
                        .merge(*usage);
                    false
                }
                ControlEvent::SystemReloaded { version } => {
                    state.reloaded = Some(*version);
                    false
                }
                _ => {
                    state.causal.push_back(Arc::clone(event));
                    state.causal.len() == MAILBOX_HIGH_WATER
                }
            }
        };
        self.ready.notify_one();
        high_water
    }

    pub fn try_recv(&self) -> Option<Arc<ControlEvent>> {
        lock(&self.state).pop()
    }

    /// Drains everything already accepted before returning `None` on closure.
    pub async fn recv(&self) -> Option<Arc<ControlEvent>> {
        loop {
            let ready = self.ready.notified();
            tokio::pin!(ready);
            ready.as_mut().enable();
            {
                let mut state = lock(&self.state);
                if let Some(event) = state.pop() {
                    return Some(event);
                }
                if state.closed {
                    return None;
                }
            }
            ready.await;
        }
    }
}

#[derive(Default)]
struct BusState {
    subscribers: BTreeMap<&'static str, Arc<SubscriberMailbox>>,
    closed: bool,
}

impl Drop for BusState {
    fn drop(&mut self) {
        for mailbox in self.subscribers.values() {
            mailbox.close();
        }
    }
}

#[derive(Clone)]
pub struct ReliableControlBus {
    state: Arc<Mutex<BusState>>,
    telemetry: TelemetryBroadcast,
}

impl ReliableControlBus {
    pub fn new(telemetry: TelemetryBroadcast) -> Self {
        Self {
            state: Arc::new(Mutex::new(BusState::default())),
            telemetry,
        }
    }

    pub fn telemetry(&self) -> TelemetryBroadcast {
        self.telemetry.clone()
    }

    pub fn subscribe(&self, name: &'static str) -> Result<Arc<SubscriberMailbox>, PcsError> {
        let mut state = lock(&self.state);
        if state.closed {
            return Err(BusError::Closed.into());
        }
        if state.subscribers.contains_key(name) {
            return Err(PcsError::Config(format!(
                "duplicate control subscriber '{name}'"
            )));
        }
        let mailbox = Arc::new(SubscriberMailbox::new());
        state.subscribers.insert(name, Arc::clone(&mailbox));
        Ok(mailbox)
    }

    pub fn unsubscribe(&self, name: &str) -> bool {
        if let Some(mailbox) = lock(&self.state).subscribers.remove(name) {
            mailbox.close();
            true
        } else {
            false
        }
    }

    pub fn publish(&self, event: ControlEvent) -> Result<(), BusError> {
        let state = lock(&self.state);
        if state.closed {
            return Err(BusError::Closed);
        }
        // The bus mutex is the publication sequencer. Readers only decrease the
        // queue length, so a rejected multicast never reaches a subset of peers.
        if event.is_causal() {
            for (&subscriber, mailbox) in &state.subscribers {
                if mailbox.queued() >= MAILBOX_HARD_CAP {
                    self.telemetry
                        .publish(TelemetryEvent::SubscriberOverloaded {
                            subscriber,
                            cap: MAILBOX_HARD_CAP,
                        });
                    return Err(BusError::SubscriberOverloaded {
                        subscriber,
                        cap: MAILBOX_HARD_CAP,
                    });
                }
            }
        }
        let event = Arc::new(event);
        for (&subscriber, mailbox) in &state.subscribers {
            if mailbox.push(&event) {
                self.telemetry.publish(TelemetryEvent::SubscriberHighWater {
                    subscriber,
                    queued: MAILBOX_HIGH_WATER,
                });
            }
        }
        match event.as_ref() {
            ControlEvent::ConsciousBroadcast(wave) => {
                self.telemetry
                    .publish(TelemetryEvent::ConsciousWaveBroadcast {
                        wave_id: wave.wave_id,
                        arena_key: wave.arena_cap.key().clone(),
                        gear: wave.gear,
                        trigger_seq: wave.trigger_seq,
                        action_ids: wave
                            .actions
                            .iter()
                            .map(|action| action.action_id.clone())
                            .collect(),
                        integrity: wave.effective_label.integrity,
                        confidentiality: wave
                            .effective_label
                            .confidentiality
                            .join(wave.arena_cap.clearance()),
                    })
            }
            ControlEvent::SystemReloaded { version } => self
                .telemetry
                .publish(TelemetryEvent::SystemReloaded { version: *version }),
            _ => {}
        }
        Ok(())
    }

    pub fn close(&self) {
        let mut state = lock(&self.state);
        state.closed = true;
        for mailbox in std::mem::take(&mut state.subscribers).into_values() {
            mailbox.close();
        }
    }
}

/// Bounded attention projection. The memory path still receives every full frame.
#[derive(Debug, Clone)]
pub struct AttentionFrame {
    pub arena_cap: ArenaCap,
    pub latest: Arc<StampedPercept>,
    pub digest: Option<WindowDigest>,
    /// Exact concern and revision for one host-originated appraisal only.
    /// This binding never enters history, telemetry, or a serialized percept.
    pub concern: Option<(Uuid, u64)>,
}

#[derive(Debug, Clone)]
pub struct WindowDigest {
    pub start_seq: u64,
    pub end_seq: u64,
    pub count: u64,
    pub label: SecurityLabel,
}

impl AttentionFrame {
    fn append(&mut self, frame: Arc<StampedPercept>) {
        // A folded observation cannot identify a unique decision opportunity.
        self.concern = None;
        let digest = self.digest.get_or_insert_with(|| WindowDigest {
            start_seq: self.latest.arena_seq,
            end_seq: self.latest.arena_seq,
            count: 1,
            label: self.latest.label.clone(),
        });
        digest.end_seq = frame.arena_seq;
        digest.count = digest.count.saturating_add(1);
        digest.label = digest.label.combine(&frame.label);
        self.latest = frame;
    }
}

type AttentionLanes = HashMap<(PerceptOriginClass, IntegrityLevel), VecDeque<AttentionFrame>>;

#[derive(Default)]
struct ArenaBucket {
    seq: u64,
    current_cap: Option<ArenaCap>,
    attention: AttentionLanes,
}

type ArenaBuckets = BTreeMap<ArenaKey, Arc<Mutex<ArenaBucket>>>;
type MemoryIntake = dyn Fn(Arc<StampedPercept>) + Send + Sync;

struct RoutingState {
    buckets: Mutex<ArenaBuckets>,
    attention_ready: Notify,
    attention_capacity: NonZeroUsize,
    memory: Arc<MemoryIntake>,
    verifier: ArenaVerifier,
    telemetry: TelemetryBroadcast,
}

#[derive(Clone)]
pub struct PerceptRouter {
    observer: Option<ReliableControlBus>,
    state: Arc<RoutingState>,
}

impl PerceptRouter {
    /// The synchronous memory intake runs inside the arena bucket lock. It must
    /// be short, infallible and must not call back into this router.
    pub fn new(
        verifier: ArenaVerifier,
        attention_capacity: NonZeroUsize,
        memory: impl Fn(Arc<StampedPercept>) + Send + Sync + 'static,
    ) -> Self {
        Self::with_telemetry(
            verifier,
            attention_capacity,
            memory,
            TelemetryBroadcast::new(),
        )
    }

    pub fn with_telemetry(
        verifier: ArenaVerifier,
        attention_capacity: NonZeroUsize,
        memory: impl Fn(Arc<StampedPercept>) + Send + Sync + 'static,
        telemetry: TelemetryBroadcast,
    ) -> Self {
        Self {
            observer: None,
            state: Arc::new(RoutingState {
                buckets: Mutex::new(BTreeMap::new()),
                attention_ready: Notify::new(),
                attention_capacity,
                memory: Arc::new(memory),
                verifier,
                telemetry,
            }),
        }
    }

    pub fn telemetry(&self) -> &TelemetryBroadcast {
        &self.state.telemetry
    }

    /// Restore ingress watermarks before registering external producers.
    pub fn restore_watermarks(&self, watermarks: impl IntoIterator<Item = (ArenaKey, u64)>) {
        let mut buckets = lock(&self.state.buckets);
        for (arena, seq) in watermarks {
            let mut bucket = lock(buckets.entry(arena).or_default());
            bucket.seq = bucket.seq.max(seq);
        }
    }

    /// Only the trusted world adapter gets this endpoint. Text is never parsed as a proof.
    pub fn with_observer(mut self, bus: ReliableControlBus) -> Self {
        self.observer = Some(bus);
        self
    }
    /// Trusted adapter side-channel. A correction never re-enters perception.
    pub fn feedback(
        &self,
        cap: &ArenaCap,
        evidence: crate::feedback::Feedback,
    ) -> Result<(), PcsError> {
        self.state.verifier.verify(cap)?;
        if cap.key() != &evidence.arena || !evidence.label.can_flow_to(cap.clearance()) {
            return Err(SecurityError::ConfidentialityFlowBlocked.into());
        }
        self.observer
            .as_ref()
            .ok_or_else(|| AccessError::TargetNotFound("feedback observer".into()))?
            .publish(ControlEvent::Feedback(evidence))?;
        Ok(())
    }
    pub fn confirm_goal(
        &self,
        cap: &ArenaCap,
        evidence: crate::schema::GoalEvidence,
    ) -> Result<(), PcsError> {
        self.state.verifier.verify(cap)?;
        if cap.key() != &evidence.arena || !evidence.label.can_flow_to(cap.clearance()) {
            return Err(SecurityError::ConfidentialityFlowBlocked.into());
        }
        self.observer
            .as_ref()
            .ok_or_else(|| AccessError::TargetNotFound("goal observer".into()))?
            .publish(ControlEvent::GoalEvidence(evidence))?;
        Ok(())
    }
    pub fn route(&self, cap: &ArenaCap, percept: Percept) -> Result<Arc<StampedPercept>, PcsError> {
        self.route_from(cap, percept, Default::default())
    }

    /// Only the adapter can label a transport path. Reports and signals
    /// never identify a speaker even when the connection has a peer.
    pub fn route_from(
        &self,
        cap: &ArenaCap,
        mut percept: Percept,
        kind: crate::schema::ObservationKind,
    ) -> Result<Arc<StampedPercept>, PcsError> {
        use crate::schema::ObservationKind;
        if matches!(kind, ObservationKind::Signal | ObservationKind::Report) {
            percept.sender_anchor = None;
        }
        self.enqueue(cap, percept, None, kind)
    }

    /// A cue changes the question asked of the executive. Only the mind writer
    /// can settle it, against its own outstanding sequence after broadcast.
    pub fn route_idle(
        &self,
        cap: &ArenaCap,
        percept: Percept,
        cue: crate::agency::Cue,
    ) -> Result<Arc<StampedPercept>, PcsError> {
        if percept.origin_class != PerceptOriginClass::InternalDmn {
            return Err(PcsError::Cancelled("idle cue on non-idle percept".into()));
        }
        let concern = match cue {
            crate::agency::Cue::Concern(id, revision) => Some((id, revision)),
            _ => None,
        };
        self.enqueue(cap, percept, concern, Default::default())
    }

    fn enqueue(
        &self,
        cap: &ArenaCap,
        percept: Percept,
        concern: Option<(Uuid, u64)>,
        observation_kind: crate::schema::ObservationKind,
    ) -> Result<Arc<StampedPercept>, PcsError> {
        self.state.verifier.verify(cap)?;
        if !percept.label.can_flow_to(cap.clearance()) {
            return Err(SecurityError::ConfidentialityFlowBlocked.into());
        }
        let bucket = {
            let mut buckets = lock(&self.state.buckets);
            Arc::clone(buckets.entry(cap.key().clone()).or_default())
        };
        let frame = {
            let mut bucket = lock(&bucket);
            self.state.verifier.verify(cap)?;
            let seq = bucket
                .seq
                .checked_add(1)
                .ok_or_else(|| PcsError::Cancelled("arena sequence exhausted".into()))?;
            bucket.seq = seq;
            if bucket.current_cap.as_ref() != Some(cap) {
                bucket.current_cap = Some(cap.clone());
                bucket.attention.clear();
            }
            let frame = Arc::new(StampedPercept {
                observation_kind,
                attachments: percept.attachments,
                percept_id: percept.percept_id,
                arena_key: cap.key().clone(),
                arena_seq: seq,
                sender_anchor: percept.sender_anchor,
                origin_class: percept.origin_class,
                label: percept.label,
                content: percept.content,
                mono_ts: percept.mono_ts,
                unix_ts: percept.unix_ts,
            });
            (self.state.memory)(Arc::clone(&frame));
            // Noise and verified-principal traffic never share a fold lane.
            let lane = bucket
                .attention
                .entry((frame.origin_class, frame.label.integrity))
                .or_default();
            if lane.len() >= self.state.attention_capacity.get() {
                if let Some(last) = lane.back_mut() {
                    last.append(Arc::clone(&frame));
                }
            } else {
                lane.push_back(AttentionFrame {
                    arena_cap: cap.clone(),
                    latest: Arc::clone(&frame),
                    digest: None,
                    concern,
                });
            }
            self.state
                .telemetry
                .publish(TelemetryEvent::PerceptStamped {
                    arena_key: frame.arena_key.clone(),
                    arena_seq: frame.arena_seq,
                    origin_class: frame.origin_class,
                    integrity: frame.label.integrity,
                    confidentiality: frame.label.confidentiality.join(cap.clearance()),
                });
            frame
        };
        self.state.attention_ready.notify_one();
        Ok(frame)
    }

    pub fn arena_keys(&self) -> Vec<ArenaKey> {
        lock(&self.state.buckets).keys().cloned().collect()
    }

    pub fn drain_attention(&self, arena: &ArenaKey) -> Vec<AttentionFrame> {
        let Some(bucket) = lock(&self.state.buckets).get(arena).cloned() else {
            return Vec::new();
        };
        let mut frames = {
            let mut bucket = lock(&bucket);
            bucket
                .attention
                .values_mut()
                .flat_map(|lane| lane.drain(..))
                .collect::<Vec<_>>()
        };
        frames.retain(|frame| self.state.verifier.verify(&frame.arena_cap).is_ok());
        frames.sort_unstable_by_key(|frame| frame.latest.arena_seq);
        frames
    }

    /// Wait for intake. A consumer drains the current arena buckets on every wake.
    pub async fn attention_ready(&self) {
        self.state.attention_ready.notified().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        clock::{MonoMs, UnixMs},
        security::{create_arena_registry, ConfidentialityScope},
    };
    use std::time::Duration;

    fn started(n: u128) -> ControlEvent {
        ControlEvent::TaskLifecycle(TaskLifecycle::Started {
            task_id: Uuid::from_u128(n),
        })
    }

    #[tokio::test(start_paused = true)]
    async fn test_subscriber_mailbox_strict_fifo_zero_tail_stall_and_interrupt_ifc(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let telemetry = TelemetryBroadcast::new();
        let mut diagnostics = telemetry.subscribe();
        let bus = ReliableControlBus::new(telemetry);
        let mailbox = bus.subscribe("acceptance")?;
        let count = MAILBOX_HIGH_WATER as u128 + 17;
        for n in 0..count {
            bus.publish(started(n))?;
            bus.publish(ControlEvent::MetabolicUsage(MetabolicUsage {
                trusted_cost: 2,
                external_cost: 3,
            }))?;
            bus.publish(ControlEvent::SystemReloaded { version: n as u64 })?;
        }
        assert!(matches!(
            diagnostics.try_recv(),
            Err(broadcast::error::TryRecvError::Lagged(_))
        ));
        assert!(
            std::iter::from_fn(|| diagnostics.try_recv().ok()).any(|event| matches!(
                event.as_ref(),
                TelemetryEvent::SubscriberHighWater {
                    subscriber: "acceptance",
                    queued: MAILBOX_HIGH_WATER
                }
            ))
        );
        let mut received = 0;
        let mut usage = None;
        let mut reloaded = None;
        // Publish no subsequent event. Every pending frame must still be readable.
        for _ in 0..(count + 2) {
            let event = tokio::time::timeout(Duration::from_millis(1), mailbox.recv())
                .await?
                .ok_or(BusError::Closed)?;
            match event.as_ref() {
                ControlEvent::TaskLifecycle(TaskLifecycle::Started { task_id }) => {
                    assert_eq!(task_id.as_u128(), received);
                    received += 1;
                }
                ControlEvent::MetabolicUsage(value) => {
                    assert!(usage.replace(*value).is_none());
                }
                ControlEvent::SystemReloaded { version } => {
                    assert!(reloaded.replace(*version).is_none());
                }
                _ => return Err("unexpected event".into()),
            }
        }
        assert_eq!(received, count);
        assert_eq!(
            usage,
            Some(MetabolicUsage {
                trusted_cost: (count * 2) as u64,
                external_cost: (count * 3) as u64
            })
        );
        assert_eq!(reloaded, Some(count as u64 - 1));
        bus.close();
        assert!(mailbox.recv().await.is_none());

        let (registrar, verifier) = create_arena_registry();
        let interrupts = TrackInterruptRegistry::new(verifier);
        let token = CancellationToken::new();
        let cap = registrar.mint_or_rotate("acceptance".into(), ConfidentialityScope::Public)?;
        let track = TrackId::from("voice");
        let registration = interrupts.register(
            &cap,
            track.clone(),
            IntegrityLevel::PrincipalVerified,
            token.clone(),
        )?;
        let (foreign, _) = create_arena_registry();
        let foreign = foreign.mint_or_rotate(cap.key().clone(), cap.clearance().clone())?;
        assert!(matches!(
            interrupts.interrupt(&foreign, &track, IntegrityLevel::PrincipalVerified),
            Err(PcsError::Security(SecurityError::InvalidArenaCap { .. }))
        ));
        assert!(matches!(
            interrupts.interrupt(&cap, &track, IntegrityLevel::UntrustedExternal),
            Err(PcsError::Security(
                SecurityError::InsufficientIntegrity { .. }
            ))
        ));
        assert!(!token.is_cancelled());
        interrupts.interrupt(&cap, &track, IntegrityLevel::PrincipalVerified)?;
        assert!(token.is_cancelled());
        drop(registration);
        assert!(matches!(
            interrupts.interrupt(&cap, &track, IntegrityLevel::PrincipalVerified),
            Err(PcsError::Access(AccessError::TargetNotFound(_)))
        ));
        Ok(())
    }

    #[test]
    fn overload_rejects_the_whole_multicast_without_consuming_fold_space() -> Result<(), PcsError> {
        let telemetry = TelemetryBroadcast::new();
        let mut diagnostics = telemetry.subscribe();
        let bus = ReliableControlBus::new(telemetry);
        let slow = bus.subscribe("slow")?;
        let fast = bus.subscribe("fast")?;
        for n in 0..MAILBOX_HARD_CAP {
            bus.publish(started(n as u128))?;
            assert!(fast.try_recv().is_some());
        }
        assert_eq!(
            bus.publish(started(MAILBOX_HARD_CAP as u128)),
            Err(BusError::SubscriberOverloaded {
                subscriber: "slow",
                cap: MAILBOX_HARD_CAP
            })
        );
        assert!(fast.try_recv().is_none());
        bus.publish(ControlEvent::SystemReloaded { version: 6 })?;
        assert!(matches!(
            fast.try_recv().as_deref(),
            Some(ControlEvent::SystemReloaded { version: 6 })
        ));
        assert_eq!(slow.queued(), MAILBOX_HARD_CAP);
        let mut saw_overload = false;
        while let Ok(event) = diagnostics.try_recv() {
            saw_overload |= matches!(
                event.as_ref(),
                TelemetryEvent::SubscriberOverloaded {
                    subscriber: "slow",
                    cap: MAILBOX_HARD_CAP
                }
            );
        }
        assert!(saw_overload);
        Ok(())
    }

    #[test]
    fn only_an_unfolded_internal_route_carries_a_concern() -> Result<(), Box<dyn std::error::Error>>
    {
        let (registrar, verifier) = create_arena_registry();
        let cap =
            registrar.mint_or_rotate("desk".into(), ConfidentialityScope::PrincipalPrivate)?;
        let router = PerceptRouter::new(verifier, NonZeroUsize::MIN, |_| {});
        let frame = |origin_class| Percept {
            attachments: Vec::new(),
            percept_id: Uuid::now_v7(),
            sender_anchor: None,
            origin_class,
            label: SecurityLabel {
                integrity: IntegrityLevel::PrincipalVerified,
                confidentiality: ConfidentialityScope::PrincipalPrivate,
            },
            content: "Same words".into(),
            mono_ts: MonoMs(0),
            unix_ts: UnixMs(0),
        };
        let id = Uuid::now_v7();
        let cue = crate::agency::Cue::Concern(id, 4);
        assert!(router
            .route_idle(&cap, frame(PerceptOriginClass::External), cue)
            .is_err());
        let idle = || frame(PerceptOriginClass::InternalDmn);
        router.route(&cap, idle())?;
        assert!(router.drain_attention(cap.key())[0].concern.is_none());
        router.route_idle(&cap, idle(), cue)?;
        assert_eq!(router.drain_attention(cap.key())[0].concern, Some((id, 4)));
        for first in [true, false] {
            for inject in [first, !first] {
                if inject {
                    router.route_idle(&cap, idle(), cue)?;
                } else {
                    router.route(&cap, idle())?;
                }
            }
            let items = router.drain_attention(cap.key());
            assert!(items.len() == 1 && items[0].concern.is_none() && items[0].digest.is_some());
        }
        Ok(())
    }

    #[test]
    fn router_preserves_concurrent_intake_order_and_digest_watermark(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (registrar, verifier) = create_arena_registry();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let memory = Arc::clone(&seen);
        let router = PerceptRouter::new(verifier, NonZeroUsize::MIN, move |frame| {
            lock(&memory).push(frame.arena_seq);
        });
        let cap = registrar.mint_or_rotate("public".into(), ConfidentialityScope::Public)?;
        std::thread::scope(|scope| -> Result<(), Box<dyn std::error::Error>> {
            let mut workers = Vec::new();
            for n in 0..32 {
                let router = &router;
                let cap = &cap;
                workers.push(scope.spawn(move || {
                    router.route(
                        cap,
                        Percept {
                            attachments: Vec::new(),
                            percept_id: Uuid::from_u128(n),
                            sender_anchor: None,
                            origin_class: PerceptOriginClass::External,
                            label: SecurityLabel {
                                integrity: IntegrityLevel::UntrustedExternal,
                                confidentiality: ConfidentialityScope::Public,
                            },
                            content: n.to_string(),
                            mono_ts: MonoMs(0),
                            unix_ts: UnixMs(0),
                        },
                    )
                }));
            }
            for worker in workers {
                worker.join().map_err(|_| "intake worker panicked")??;
            }
            Ok(())
        })?;
        assert!(lock(&seen).iter().copied().eq(1..=32));
        let frames = router.drain_attention(cap.key());
        assert_eq!(frames.len(), 1);
        let digest = frames[0].digest.as_ref().ok_or("missing folded window")?;
        assert_eq!(
            (digest.start_seq, digest.end_seq, digest.count),
            (1, 32, 32)
        );
        assert_eq!(frames[0].latest.arena_seq, 32);
        Ok(())
    }
}
