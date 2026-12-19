//! Arena-scoped action admission, execution state and task supervision.

pub mod builtins;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};

use pcs_core::{
    action_ctx::{ActionContext, ActionGrant, ActionServices, Boundary},
    bus::{
        ControlEvent, PerceptRouter, ReliableControlBus, SubscriberMailbox, TaskLifecycle,
        TelemetryEvent, TelemetryTaskPhase, TrackInterruptRegistry,
    },
    clock::TimeSource,
    error::{AccessError, BusError, PcsError, SecurityError},
    plugin::valid_plugin_id,
    ports::CapabilityPlugin,
    schema::{
        ActionEnvelope, ActionExecutionReport, ActionId, ActivityPhase, ActivityState,
        ArenaTrackView, ConsciousWave, DeliveryReceipt, ExecutionState, Percept,
        PerceptOriginClass, Revision, RunningTask, TrackId,
    },
    security::{ArenaCap, ArenaKey, ConfidentialityScope, IntegrityLevel, SecurityLabel},
    state::StateWriter,
};
use tokio::{
    sync::{mpsc, oneshot},
    task::{Id, JoinError, JoinSet},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::executive::INTROSPECTION_ACTION;
use builtins::{
    speech_report, IntrospectionCapability, SpeechCapability, ToolInvokeCapability, SPEECH_ACTION,
    TOOL_PREFIX,
};

const ACTION_TIMEOUT: Duration = Duration::from_secs(60);
const CANCELLATION_GRACE: Duration = Duration::from_millis(250);
pub(crate) const BUS_RETRY: Duration = Duration::from_millis(5);

type TaskResult = Result<ActionExecutionReport, PcsError>;
type Catalog = BTreeMap<(ArenaKey, ActionId), Binding>;
type TaskCancel = (Uuid, oneshot::Sender<Result<bool, PcsError>>);
type Registered = (String, Arc<dyn CapabilityPlugin>);
type DynamicUpdate = (
    Vec<Arc<dyn CapabilityPlugin>>,
    oneshot::Sender<Result<(), PcsError>>,
);

/// Freeze the admission contract with the public catalog. A plugin can change
/// its offerings only through a successful replacement of the whole snapshot.
struct Binding {
    external: bool,
    plugin: Arc<dyn CapabilityPlugin>,
    clearance: ConfidentialityScope,
    min_integrity: IntegrityLevel,
    track: Option<TrackId>,
    continuous: bool,
}

impl Binding {
    fn check(
        &self,
        cap: &ArenaCap,
        label: &SecurityLabel,
        track: &Option<TrackId>,
    ) -> Result<(), PcsError> {
        if cap.clearance() != &self.clearance || !label.can_flow_to(&self.clearance) {
            return Err(SecurityError::ConfidentialityFlowBlocked.into());
        }
        if label.integrity < self.min_integrity {
            return Err(SecurityError::InsufficientIntegrity {
                caller: label.integrity,
                required: self.min_integrity,
            }
            .into());
        }
        if track != &self.track {
            return Err(AccessError::TargetNotFound(
                "action track does not match the catalog".into(),
            )
            .into());
        }
        Ok(())
    }
}

fn valid_catalog_id(id: &str) -> bool {
    id.len() <= 128
        && id.split('/').all(|part| {
            !matches!(part, "" | "." | "..")
                && part
                    .chars()
                    .all(|c| c.is_alphanumeric() || matches!(c, '-' | '_' | '.' | ':'))
        })
}

/// Privileged host control. Hand this only to the authenticated control plane.
#[derive(Clone)]
pub struct TaskCancellationHandle(mpsc::Sender<TaskCancel>);

impl TaskCancellationHandle {
    pub async fn cancel(&self, task_id: Uuid) -> Result<bool, PcsError> {
        let (reply, result) = oneshot::channel();
        self.0
            .send((task_id, reply))
            .await
            .map_err(|_| coordinator_stopping())?;
        result.await.map_err(|_| coordinator_stopping())?
    }
}

/// Host-only authority to replace the whole runtime extension set. Never pass
/// this handle to a plugin. Each adapter owns the track named by its plugin ID
/// and must qualify its action IDs as `<plugin_id>/<generation>`, using fresh
/// generations even after removal. Preserve the Arc for unchanged adapters.
#[derive(Clone)]
pub struct DynamicCatalogHandle(mpsc::Sender<DynamicUpdate>);

impl DynamicCatalogHandle {
    /// Await the acknowledgement before retiring the old adapters. Success
    /// means the new snapshot is visible and removed leases are cancelled,
    /// not that the workers have all finished reporting their last effects.
    pub async fn replace(&self, plugins: Vec<Arc<dyn CapabilityPlugin>>) -> Result<(), PcsError> {
        let (reply, result) = oneshot::channel();
        self.0
            .send((plugins, reply))
            .await
            .map_err(|_| coordinator_stopping())?;
        result.await.map_err(|_| coordinator_stopping())?
    }
}

fn coordinator_stopping() -> PcsError {
    PcsError::Cancelled("actuation coordinator is stopping".into())
}

/// The core bus rejects the whole multicast on overload. Keep the head in
/// place until readers have caught up, and let the caller drain its own inbox.
pub(crate) fn flush_events(
    bus: &ReliableControlBus,
    events: &mut VecDeque<ControlEvent>,
) -> Result<(), PcsError> {
    while let Some(event) = events.front() {
        match bus.publish(event.clone()) {
            Ok(()) => {
                events.pop_front();
            }
            Err(BusError::SubscriberOverloaded { .. }) => return Ok(()),
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

struct Running {
    external: bool,
    revision: Option<Revision>,
    pulse: tokio::sync::watch::Sender<()>,
    wave_id: Uuid,
    cap: ArenaCap,
    label: SecurityLabel,
    cancel: CancellationToken,
    progress: Option<Arc<Mutex<DeliveryReceipt>>>,
    review_hops: Option<u8>,
}

pub struct ActuationCoordinator {
    mind: Option<pcs_core::state::StateReader<pcs_core::schema::MindState>>,
    review_lineage: crate::attention::ReviewLineage,
    writer: StateWriter<ExecutionState>,
    state: ExecutionState,
    control: ReliableControlBus,
    tracks: TrackInterruptRegistry,
    router: PerceptRouter,
    services: ActionServices,
    clock: Arc<dyn TimeSource>,
    plugins: Vec<Registered>,
    arenas: Vec<ArenaTrackView>,
    dynamic: Vec<Registered>,
    dynamic_updates: DynamicCatalogHandle,
    dynamic_rx: mpsc::Receiver<DynamicUpdate>,
    catalog: Catalog,
    arena_updates: mpsc::Sender<Vec<ArenaTrackView>>,
    arena_rx: mpsc::Receiver<Vec<ArenaTrackView>>,
    cancellations: TaskCancellationHandle,
    cancellation_rx: mpsc::Receiver<TaskCancel>,
    boundaries: mpsc::Sender<Boundary>,
    boundary_rx: mpsc::Receiver<Boundary>,
    running: BTreeMap<Uuid, Running>,
    task_ids: HashMap<Id, Uuid>,
    workers: JoinSet<TaskResult>,
    outbox: VecDeque<ControlEvent>,
}

impl ActuationCoordinator {
    pub fn new(
        writer: StateWriter<ExecutionState>,
        control: ReliableControlBus,
        tracks: TrackInterruptRegistry,
        router: PerceptRouter,
        services: ActionServices,
        clock: Arc<dyn TimeSource>,
    ) -> Self {
        let mut plugins: Vec<Arc<dyn CapabilityPlugin>> = vec![Arc::new(IntrospectionCapability)];
        if services.effector.is_some() {
            plugins.push(Arc::new(SpeechCapability));
        }
        for (id, tool) in services.tools.iter() {
            let mut descriptor = tool.descriptor();
            descriptor.tool_id.clone_from(id);
            plugins.push(Arc::new(ToolInvokeCapability::new(descriptor)));
        }
        let (arena_updates, arena_rx) = mpsc::channel(32);
        let (dynamic_updates, dynamic_rx) = mpsc::channel(4);
        let (cancel, cancellation_rx) = mpsc::channel(32);
        let (boundaries, boundary_rx) = mpsc::channel(64);
        Self {
            writer,
            mind: None,
            state: ExecutionState::default(),
            control,
            tracks,
            router,
            services,
            clock,
            plugins: plugins
                .into_iter()
                .map(|p| (p.plugin_id().to_owned(), p))
                .collect(),
            catalog: BTreeMap::new(),
            arenas: Vec::new(),
            dynamic: Vec::new(),
            dynamic_updates: DynamicCatalogHandle(dynamic_updates),
            dynamic_rx,
            review_lineage: Default::default(),
            arena_updates,
            arena_rx,
            cancellations: TaskCancellationHandle(cancel),
            cancellation_rx,
            boundaries,
            boundary_rx,
            running: BTreeMap::new(),
            task_ids: HashMap::new(),
            workers: JoinSet::new(),
            outbox: VecDeque::new(),
        }
    }

    pub fn with_mind(
        mut self,
        reader: pcs_core::state::StateReader<pcs_core::schema::MindState>,
    ) -> Self {
        self.mind = Some(reader);
        self
    }
    pub fn review_lineage(&self) -> crate::attention::ReviewLineage {
        self.review_lineage.clone()
    }

    pub fn register_plugin(&mut self, plugin: Arc<dyn CapabilityPlugin>) -> Result<(), PcsError> {
        let id = plugin.plugin_id();
        if !valid_plugin_id(id) || matches!(id, SPEECH_ACTION | INTROSPECTION_ACTION) {
            return Err(PcsError::Config("invalid or reserved capability ID".into()));
        }
        if self.plugins.iter().any(|(known, _)| known == id) {
            return Err(PcsError::Config(format!("duplicate capability {id}")));
        }
        self.plugins.push((id.to_owned(), plugin));
        Ok(())
    }

    /// Send a replacement snapshot of available arenas and physical tracks.
    pub fn arena_updates(&self) -> mpsc::Sender<Vec<ArenaTrackView>> {
        self.arena_updates.clone()
    }

    pub fn task_cancellations(&self) -> TaskCancellationHandle {
        self.cancellations.clone()
    }

    pub fn dynamic_catalog(&self) -> DynamicCatalogHandle {
        self.dynamic_updates.clone()
    }

    pub fn set_active_arenas(&mut self, arenas: &[ArenaTrackView]) -> Result<(), PcsError> {
        self.install_catalog(arenas.to_vec(), self.dynamic.clone())
    }

    fn replace_dynamic(&mut self, plugins: Vec<Arc<dyn CapabilityPlugin>>) -> Result<(), PcsError> {
        let dynamic = plugins
            .into_iter()
            .map(|plugin| (plugin.plugin_id().to_owned(), plugin))
            .collect();
        self.install_catalog(self.arenas.clone(), dynamic)
    }

    fn install_catalog(
        &mut self,
        arenas: Vec<ArenaTrackView>,
        dynamic: Vec<Registered>,
    ) -> Result<(), PcsError> {
        let mut owners: BTreeSet<_> = self.plugins.iter().map(|(id, _)| id.as_str()).collect();
        for (id, _) in &dynamic {
            if !valid_plugin_id(id)
                || matches!(id.as_str(), SPEECH_ACTION | INTROSPECTION_ACTION)
                || !owners.insert(id)
            {
                return Err(PcsError::Config(
                    "invalid or duplicate dynamic capability".into(),
                ));
            }
        }
        let mut action_space = BTreeMap::new();
        let mut methods = BTreeMap::new();
        let mut catalog = Catalog::new();
        for arena in &arenas {
            let mut tracks = BTreeSet::new();
            if arena.arena_key.as_ref().trim().is_empty()
                || matches!(&arena.clearance, ConfidentialityScope::ArenaScoped(key) if key != &arena.arena_key)
                || arena
                    .tracks
                    .iter()
                    .any(|track| !valid_catalog_id(track.as_ref()) || !tracks.insert(track))
            {
                return Err(PcsError::Config(
                    "invalid arena or track declaration".into(),
                ));
            }
            let mut actions = Vec::new();
            let fixed = self.plugins.iter().map(|p| (p, false));
            let extensions = dynamic.iter().map(|p| (p, true));
            for ((owner, plugin), runtime) in fixed.chain(extensions) {
                if plugin.plugin_id() != owner {
                    return Err(PcsError::Config(
                        "capability ID changed after registration".into(),
                    ));
                }
                // Only the host bridge may assign a shared resource. The external
                // process never receives the arena track list or chooses a track.
                let exclusive;
                let view = if runtime {
                    let assigned = plugin.assigned_resource();
                    let track = TrackId::from(assigned.unwrap_or(owner));
                    if assigned.is_some_and(|id| {
                        !valid_catalog_id(id) || id.contains('.') || id.contains('/')
                    }) {
                        return Err(PcsError::Config("invalid assigned resource".into()));
                    }
                    if assigned.is_none() && tracks.contains(&track) {
                        return Err(PcsError::Config(format!("duplicate track {owner}")));
                    }
                    exclusive = ArenaTrackView {
                        tracks: Arc::from([track]),
                        ..arena.clone()
                    };
                    &exclusive
                } else {
                    arena
                };
                let continuous = plugin.continuous();
                for action in plugin.available_actions(std::slice::from_ref(view)) {
                    let id = action.action_id.as_ref();
                    let key = (arena.arena_key.clone(), action.action_id.clone());
                    if runtime
                        && (action.track_id.as_ref() != view.tracks.first()
                            || !id
                                .split_once('/')
                                .is_some_and(|(prefix, _)| prefix == owner)
                            || self
                                .catalog
                                .get(&key)
                                .is_some_and(|previous| !Arc::ptr_eq(&previous.plugin, plugin)))
                    {
                        return Err(PcsError::Config(format!(
                            "invalid track, foreign action or reused generation for {owner}"
                        )));
                    }
                    let reserved = matches!(id, SPEECH_ACTION | INTROSPECTION_ACTION)
                        || id.starts_with(TOOL_PREFIX);
                    if !valid_catalog_id(id)
                        || (reserved && id != owner)
                        || matches!(id, "__pcs_no_action__" | "memory.retain")
                        || id.starts_with("memory.invalidate/")
                        || id.starts_with("memory.disclose/")
                        || action.description.trim().is_empty()
                        || !action.parameters_schema.is_object()
                        || (!runtime
                            && action
                                .track_id
                                .as_ref()
                                .is_some_and(|track| !tracks.contains(track)))
                        || catalog
                            .insert(
                                key,
                                Binding {
                                    external: runtime,
                                    plugin: Arc::clone(plugin),
                                    clearance: arena.clearance.clone(),
                                    min_integrity: action.min_integrity,
                                    track: action.track_id.clone(),
                                    continuous,
                                },
                            )
                            .is_some()
                    {
                        return Err(PcsError::Config(format!(
                            "invalid or duplicate action for {owner} in arena {}",
                            arena.arena_key
                        )));
                    }
                    if !continuous {
                        if let Some(method) = plugin.method() {
                            methods
                                .entry(arena.arena_key.clone())
                                .or_insert_with(BTreeMap::new)
                                .insert(action.action_id.clone(), method);
                        }
                    }
                    actions.push(action);
                }
            }
            if action_space
                .insert(arena.arena_key.clone(), Arc::from(actions))
                .is_some()
            {
                return Err(PcsError::Config(format!(
                    "duplicate arena {}",
                    arena.arena_key
                )));
            }
        }
        for (id, task) in &self.state.running_tasks {
            let Some(run) = self.running.get(id) else {
                continue;
            };
            let key = (task.arena_key.clone(), task.action_id.clone());
            let retained =
                self.catalog
                    .get(&key)
                    .zip(catalog.get(&key))
                    .is_some_and(|(old, new)| {
                        Arc::ptr_eq(&old.plugin, &new.plugin)
                            && old.continuous == new.continuous
                            && self.services.verifier.verify(&run.cap).is_ok()
                            && new.check(&run.cap, &run.label, &task.track_id).is_ok()
                    });
            if !retained {
                run.cancel.cancel();
            }
        }
        self.arenas = arenas;
        self.dynamic = dynamic;
        self.catalog = catalog;
        self.state.action_space = action_space;
        self.state.methods = Arc::new(methods);
        self.publish_state();
        Ok(())
    }

    fn publish_state(&mut self) {
        self.writer.publish(self.state.clone());
    }

    fn accept_wave(&mut self, wave: &ConsciousWave) {
        let label = wave
            .trigger_tail
            .iter()
            .fold(wave.effective_label.clone(), |label, turn| {
                label.combine(&turn.label)
            });
        let mut seen = BTreeSet::new();
        for envelope in &wave.actions {
            if !seen.insert(envelope.task_id) || self.running.contains_key(&envelope.task_id) {
                continue;
            }
            if let Err(error) = self.start(wave, &label, envelope.clone()) {
                self.outbox
                    .push_back(ControlEvent::TaskLifecycle(TaskLifecycle::Failed {
                        task_id: envelope.task_id,
                        reason: error.to_string(),
                    }));
            }
        }
    }

    fn start(
        &mut self,
        wave: &ConsciousWave,
        label: &SecurityLabel,
        envelope: ActionEnvelope,
    ) -> Result<(), PcsError> {
        self.services.verifier.verify(&wave.arena_cap)?;
        let arena = wave.arena_cap.key();
        let binding = self
            .catalog
            .get(&(arena.clone(), envelope.action_id.clone()))
            .ok_or_else(|| AccessError::TargetNotFound(envelope.action_id.to_string()))?;
        binding.check(&wave.arena_cap, label, &envelope.track_id)?;
        if !binding.plugin.accepts_arguments(&envelope.args) {
            return Err(PcsError::Config("invalid method arguments".into()));
        }
        let plugin = Arc::clone(&binding.plugin);
        let continuous = binding.continuous;
        let introspection = envelope.action_id.as_ref() == INTROSPECTION_ACTION;
        let review_hops = introspection.then(|| {
            envelope
                .args
                .get("introspection_hops")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(1)
                .clamp(1, 3) as u8
        });
        let progress = (envelope.action_id.as_ref() == SPEECH_ACTION)
            .then(|| Arc::new(Mutex::new(DeliveryReceipt::default())));
        let cancel = CancellationToken::new();
        let task_id = envelope.task_id;
        if self.state.running_tasks.values().any(|t| {
            t.arena_key == *arena
                && ((continuous && t.action_id == envelope.action_id)
                    || ((continuous || t.activity.is_some())
                        && t.track_id.is_some()
                        && t.track_id == envelope.track_id))
        }) {
            return Err(PcsError::Cancelled(
                "continuous activity already owns this track".into(),
            ));
        }
        let external = binding.external;
        let grant = ActionGrant {
            task_id,
            arena_cap: wave.arena_cap.clone(),
            security_label: label.clone(),
            gear: wave.gear,
            track: envelope.track_id.clone(),
            trigger_seq: wave.trigger_seq,
            trigger_tail: wave.trigger_tail.clone(),
            needs_deep_recall: wave.needs_deep_recall || introspection,
            cancel_token: cancel.clone(),
        };
        let (ctx, lease_guard) = if continuous {
            ActionContext::mint_continuous(grant, &self.services, self.boundaries.clone())?
        } else {
            ActionContext::mint(grant, &self.services)?
        };
        let (pulse, mut heartbeat) = tokio::sync::watch::channel(());
        let track_guard = envelope
            .track_id
            .clone()
            .map(|track| {
                self.tracks
                    .register(&wave.arena_cap, track, label.integrity, cancel.clone())
            })
            .transpose()?;
        let task = RunningTask {
            activity: continuous.then(|| ActivityState {
                modulators: self.mind.as_ref().map(|m| m.load().modulators),
                revision: 1,
                committed: 0,
                phase: ActivityPhase::Running,
                instruction: envelope
                    .args
                    .get("instruction")
                    .and_then(|s| s.as_str())
                    .unwrap_or_default()
                    .chars()
                    .take(512)
                    .collect(),
                pending: false,
                trigger_seq: wave.trigger_seq,
            }),
            task_id,
            arena_key: arena.clone(),
            action_id: envelope.action_id.clone(),
            track_id: envelope.track_id.clone(),
            label: label.clone(),
            started_mono_ms: self.clock.mono_now(),
        };
        self.state.running_tasks.insert(task_id, task.clone());
        self.publish_state();
        if let Err(error) =
            self.control
                .publish(ControlEvent::TaskLifecycle(TaskLifecycle::Started {
                    task_id,
                }))
        {
            self.state.running_tasks.remove(&task_id);
            self.publish_state();
            return Err(error.into());
        }
        // A rejected dispatch must never cancel work it failed to supersede.
        for id in &envelope.cancel_tasks {
            if let Some(task) = self.running.get(id).filter(|task| {
                task.cap == wave.arena_cap
                    && label.integrity >= task.label.integrity
                    && label.can_flow_to(&task.label.confidentiality)
            }) {
                task.cancel.cancel();
            }
        }
        self.trace_task(
            wave.wave_id,
            &task,
            &wave.arena_cap,
            TelemetryTaskPhase::Started,
            None,
        );
        let worker_cancel = cancel.clone();
        let worker_progress = progress.clone();
        let receipts = self.control.clone();
        let telemetry = self.control.telemetry().clone();
        let speech_arena = arena.clone();
        let seq = wave.trigger_seq;
        let confidentiality = label.confidentiality.join(wave.arena_cap.clearance());
        let origin =
            pcs_core::bus::RequestOrigin::new(arena, seq, label, Some(wave.wave_id), Some(task_id));
        let worker = self.workers.spawn(async move {
            let _track_guard = track_guard;
            let _lease_guard = lease_guard;
            if worker_cancel.is_cancelled() {
                return Err(PcsError::Cancelled("action cancelled before launch".into()));
            }
            let action = async {
                match worker_progress.as_deref() {
                    Some(progress) => {
                        SpeechCapability
                            .deliver(envelope, ctx, progress, |segment_index, text| {
                                // Saturation can defer visibility to the final, complete receipt.
                                // Never retry a physical write after an internal queue failure.
                                if let Err(e)=receipts.publish(ControlEvent::Consumed{task_id,index:segment_index,text:text.to_owned()}) {
                                    tracing::warn!(%e,"prefix deferred until terminal verification");
                                }
                                telemetry.publish(TelemetryEvent::SpeechSegmentDelivered {
                                    arena_key: speech_arena.clone(),
                                    task_id,
                                    arena_seq: seq,
                                    segment_index,
                                    text: text.to_owned(),
                                    confidentiality: confidentiality.clone(),
                                });
                            })
                            .await
                    }
                    None => plugin.execute(envelope, ctx).await,
                }
            };
            let action=origin.scope(action);
            tokio::pin!(action);
            let reason = tokio::select! {
                biased;
                result = &mut action => return result,
                () = worker_cancel.cancelled() => "action cancelled",
                () = async {
                    if continuous{
                        while matches!(tokio::time::timeout(ACTION_TIMEOUT,heartbeat.changed()).await,Ok(Ok(()))){}
                    }else{tokio::time::sleep(ACTION_TIMEOUT).await;}
                } => "action timed out",
            };
            worker_cancel.cancel();
            tokio::time::timeout(CANCELLATION_GRACE, action)
                .await
                .unwrap_or_else(|_| Err(PcsError::Cancelled(reason.into())))
        });
        self.task_ids.insert(worker.id(), task_id);
        self.running.insert(
            task_id,
            Running {
                external,
                revision: None,
                pulse,
                wave_id: wave.wave_id,
                cap: wave.arena_cap.clone(),
                label: label.clone(),
                cancel,
                progress,
                review_hops,
            },
        );
        Ok(())
    }

    fn finish(&mut self, joined: Result<(Id, TaskResult), JoinError>) {
        let (worker, mut result) = match joined {
            Ok(pair) => pair,
            Err(error) => (
                error.id(),
                Err(PcsError::Cancelled(format!(
                    "action worker stopped: {error}"
                ))),
            ),
        };
        let Some(task_id) = self.task_ids.remove(&worker) else {
            return;
        };
        let Some(task) = self.running.remove(&task_id) else {
            return;
        };
        let state = self.state.running_tasks.remove(&task_id);
        self.publish_state();
        if let (Some(progress), Err(error)) = (task.progress.as_deref(), &result) {
            // The actor retains acknowledged segments even if the worker is forced to exit.
            result = Ok(speech_report(progress, true, Some(error.to_string())));
        }
        if let Some(hops) = task.review_hops {
            result = result.and_then(|report| {
                if task.cancel.is_cancelled() {
                    return Err(PcsError::Cancelled("introspection cancelled".into()));
                }
                let review = report
                    .summary
                    .as_deref()
                    .ok_or_else(|| PcsError::Inference {
                        message: "missing review".into(),
                        retriable: false,
                    })?;
                let id = Uuid::now_v7();
                self.review_lineage.record(&task.cap, id, hops);
                if let Err(e) = IntrospectionCapability::publish_review(
                    id,
                    &self.router,
                    &task.cap,
                    &task.label,
                    review,
                    self.clock.as_ref(),
                ) {
                    self.review_lineage.take(&task.cap, id);
                    return Err(e);
                }
                Ok(report)
            });
        }
        let phase = match &result {
            _ if task.cancel.is_cancelled() => TelemetryTaskPhase::Cancelled,
            Err(PcsError::Access(AccessError::LeaseRevoked { .. })) => {
                TelemetryTaskPhase::Cancelled
            }
            Err(_) => TelemetryTaskPhase::Failed,
            Ok(report)
                if report
                    .delivery
                    .as_ref()
                    .is_some_and(|receipt| receipt.interrupted) =>
            {
                TelemetryTaskPhase::Failed
            }
            Ok(_) => TelemetryTaskPhase::Finished,
        };
        if let Some(state) = state.as_ref() {
            self.trace_task(
                task.wave_id,
                state,
                &task.cap,
                phase,
                Some(self.clock.mono_now().elapsed_since(state.started_mono_ms)),
            );
        }
        let event = match result {
            _ if matches!(phase, TelemetryTaskPhase::Cancelled)
                && !matches!(&result,Ok(report) if report.delivery.is_some()) =>
            {
                TaskLifecycle::Cancelled { task_id }
            }
            Ok(report) => TaskLifecycle::Finished { task_id, report },
            Err(error) => TaskLifecycle::Failed {
                task_id,
                reason: error.to_string(),
            },
        };
        self.outbox.push_back(ControlEvent::TaskLifecycle(event));
    }

    fn trace_task(
        &self,
        wave_id: Uuid,
        task: &RunningTask,
        cap: &ArenaCap,
        phase: TelemetryTaskPhase,
        duration_ms: Option<u64>,
    ) {
        self.control
            .telemetry()
            .publish(TelemetryEvent::TaskStateChanged {
                wave_id,
                task_id: task.task_id,
                arena_key: task.arena_key.clone(),
                action_id: task.action_id.clone(),
                track_id: task.track_id.clone(),
                phase,
                duration_ms,
                confidentiality: task.label.confidentiality.join(cap.clearance()),
            });
    }

    fn revise(&mut self, rev: &Revision) {
        let Some(run) = self.running.get_mut(&rev.task) else {
            return;
        };
        if run.cancel.is_cancelled()
            || run.cap != rev.cap
            || run.label != rev.label
            || self.services.verifier.verify(&run.cap).is_err()
        {
            return;
        }
        let Some(activity) = self
            .state
            .running_tasks
            .get_mut(&rev.task)
            .and_then(|t| t.activity.as_mut())
        else {
            return;
        };
        if activity.propose(rev) {
            run.revision = Some(rev.clone());
            self.publish_state();
        }
    }
    fn boundary(&mut self, b: Boundary) {
        let Some(run) = self.running.get_mut(&b.task) else {
            return;
        };
        let Some(activity) = self
            .state
            .running_tasks
            .get_mut(&b.task)
            .and_then(|t| t.activity.as_mut())
        else {
            return;
        };
        if self.services.verifier.verify(&run.cap).is_err() {
            run.cancel.cancel();
            return;
        }
        if run.cancel.is_cancelled() || !b.valid(&run.label) {
            return;
        }
        let previous = activity.clone();
        activity.modulators = self.mind.as_ref().map(|m| m.load().modulators);
        if !activity.advance(b.version, b.committed, b.blocked, run.revision.as_ref()) {
            return;
        }
        run.revision = None;
        run.pulse.send_replace(());
        // Untrusted state changes can halt effects but cannot mint internal stimuli.
        if !run.external
            && activity.phase == ActivityPhase::Blocked
            && previous.phase != ActivityPhase::Blocked
        {
            // One evidence edge, never a frame stream. Preserve the original effective scope.
            if let Err(err) = self.router.route(
                &run.cap,
                Percept {
                    percept_id: Uuid::now_v7(),
                    sender_anchor: None,
                    attachments: vec![],
                    label: run.label.clone(),
                    origin_class: PerceptOriginClass::InternalDmn,
                    content: "当前活动遇到阻碍，考虑调整意图、等待或在自然边界结束。".into(),
                    mono_ts: self.clock.mono_now(),
                    unix_ts: self.clock.unix_now(),
                },
            ) {
                tracing::warn!(%err,"cannot route progress edge");
                run.cancel.cancel();
            }
        }
        let changed = activity.modulators != previous.modulators
            || activity.committed != previous.committed
            || activity.phase != previous.phase
            || activity.revision != previous.revision;
        b.acknowledge(activity.clone());
        if changed {
            self.publish_state();
        }
    }
    fn stop_work(&mut self) {
        self.dynamic_rx.close();
        while let Ok((_, reply)) = self.dynamic_rx.try_recv() {
            let _ = reply.send(Err(coordinator_stopping()));
        }
        self.cancellation_rx.close();
        while let Ok((_, reply)) = self.cancellation_rx.try_recv() {
            let _ = reply.send(Err(coordinator_stopping()));
        }
        for task in self.running.values() {
            task.cancel.cancel();
        }
    }

    /// The host stops intake first and keeps the bus and monitor running until
    /// this actor joins its workers and publishes their terminal lifecycle events.
    pub async fn run(
        mut self,
        mailbox: Arc<SubscriberMailbox>,
        shutdown: CancellationToken,
    ) -> Result<(), PcsError> {
        let mut stopping = false;
        let mut inbox_open = true;
        loop {
            if let Err(error) = flush_events(&self.control, &mut self.outbox) {
                self.stop_work();
                self.workers.shutdown().await;
                self.state.running_tasks.clear();
                self.publish_state();
                return Err(error);
            }
            if stopping && self.workers.is_empty() && self.outbox.is_empty() {
                return Ok(());
            }
            tokio::select! {
                biased;
                () = shutdown.cancelled(), if !stopping => {
                    stopping = true;
                    self.stop_work();
                }
                Some(joined) = self.workers.join_next_with_id(), if !self.workers.is_empty() => self.finish(joined),
                Some((task_id, reply)) = self.cancellation_rx.recv(), if !stopping => {
                    if !reply.is_closed() {
                        let task = self.running.get(&task_id);
                        if let Some(task) = task { task.cancel.cancel(); }
                        let _ = reply.send(Ok(task.is_some()));
                    }
                }
                Some((plugins, reply)) = self.dynamic_rx.recv(), if !stopping => {
                    if !reply.is_closed() {
                        let _ = reply.send(self.replace_dynamic(plugins));
                    }
                }
                Some(arenas) = self.arena_rx.recv(), if !stopping => {
                    if let Err(error) = self.set_active_arenas(&arenas) { tracing::warn!(%error, "action catalog update rejected"); }
                }
                event = mailbox.recv(), if inbox_open => match event.as_deref() {
                    Some(ControlEvent::Revise(rev)) if !stopping =>self.revise(rev),
                    Some(ControlEvent::ConsciousBroadcast(wave)) if !stopping => self.accept_wave(wave),
                    Some(_) => {},
                    None => {
                        inbox_open = false;
                        stopping = true;
                        self.stop_work();
                    }
                },
                Some(b)=self.boundary_rx.recv(), if !stopping => self.boundary(b),
                () = tokio::time::sleep(BUS_RETRY), if !self.outbox.is_empty() => {},
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        cortices::{tests::world, CorticalHub},
        memory::{
            sqlite_actor::{SqliteOptions, SqliteStoreHandle},
            MemoryOrchestrator, MemoryRuntime, SqliteGraphLtm,
        },
        mind::MindModule,
        monitor::MonitorModule,
    };
    use pcs_core::{
        bus::TelemetryBroadcast,
        clock::{MonoMs, TokioWallClock, UnixMs},
        future::BoxFuture,
        ports::{
            CortexScope, CorticesPort, EffectorPort, EmbeddingPort, GenerationOutput,
            GeneratorInput, GeneratorPort, JudgePort, MemoryQueryPort, SegmentSource,
            SegmentStream, ToolCallScope, ToolHandler,
        },
        schema::{
            ActionDescriptor, ArenaContextSnapshot, EmotionTrace, Entity, EntityFacet, Gear,
            JudgeInput, JudgeVerdict, ModelTaskRole, Percept, PerceptOriginClass,
            PerformativeSegment, QoSClass, RecallQuery, RecalledEpisode, SeedLoreFile, SegmentAck,
            StampedPercept, TemporalGoal, ToolDescriptor, ToolOutput, TurnEntry, TurnRole,
            VerifiedOutcome,
        },
        security::create_arena_registry,
        state::create_state_slot,
    };
    use serde_json::{json, Value};
    use std::{
        num::NonZeroUsize,
        sync::{
            atomic::{AtomicUsize, Ordering},
            PoisonError,
        },
    };

    #[derive(Default)]
    struct OfflineModels {
        prompts: Mutex<Vec<String>>,
    }

    impl JudgePort for OfflineModels {
        fn evaluate<'a>(
            &'a self,
            _: ModelTaskRole,
            _: &'a JudgeInput<'a>,
            _: QoSClass,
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
    }

    impl EmbeddingPort for OfflineModels {
        fn embed<'a>(
            &'a self,
            _: &'a str,
            _: QoSClass,
            _: CancellationToken,
        ) -> BoxFuture<'a, Result<Vec<f32>, PcsError>> {
            Box::pin(async { Ok(vec![1.0, 0.0]) })
        }
    }

    struct Sentences(VecDeque<&'static str>);

    impl SegmentSource for Sentences {
        fn next(&mut self) -> BoxFuture<'_, Result<Option<PerformativeSegment>, PcsError>> {
            Box::pin(async {
                Ok(self.0.pop_front().map(|text| PerformativeSegment {
                    text: text.into(),
                    affect_tag: None,
                }))
            })
        }
    }

    impl GeneratorPort for OfflineModels {
        fn generate<'a>(
            &'a self,
            input: &'a GeneratorInput<'a>,
            _: QoSClass,
            _: CancellationToken,
        ) -> BoxFuture<'a, Result<GenerationOutput, PcsError>> {
            Box::pin(async move {
                self.prompts
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(input.prompt.into());
                Ok(GenerationOutput {
                    text: if input
                        .response_schema
                        .is_some_and(|s| s["properties"].get("reflection").is_some())
                    {
                        r#"{"reflection":"reviewed commitment"}"#.into()
                    } else {
                        "{}".into()
                    },
                    usage_tokens: 0,
                })
            })
        }
        fn stream<'a>(
            &'a self,
            input: &'a GeneratorInput<'a>,
            _: QoSClass,
            _: CancellationToken,
        ) -> BoxFuture<'a, Result<SegmentStream, PcsError>> {
            Box::pin(async move {
                self.prompts
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(input.prompt.into());
                let source: SegmentStream = Box::new(Sentences(VecDeque::from([
                    "First. ",
                    "First. ",
                    "Second. ",
                    "First. ",
                    "Never delivered.",
                ])));
                Ok(source)
            })
        }
    }

    struct InterruptAfterSecond {
        tracks: TrackInterruptRegistry,
        physical: Mutex<Vec<String>>,
    }

    impl EffectorPort for InterruptAfterSecond {
        fn deliver_segment<'a>(
            &'a self,
            cap: &'a ArenaCap,
            track: &'a pcs_core::schema::TrackId,
            segment: PerformativeSegment,
            cancel: CancellationToken,
        ) -> BoxFuture<'a, Result<SegmentAck, PcsError>> {
            Box::pin(async move {
                if cancel.is_cancelled() {
                    return Err(PcsError::Cancelled("already interrupted".into()));
                }
                let count = {
                    let mut physical = self.physical.lock().unwrap_or_else(PoisonError::into_inner);
                    physical.push(segment.text);
                    physical.len()
                };
                if count == 2 {
                    self.tracks
                        .interrupt(cap, track, IntegrityLevel::PrincipalVerified)?;
                }
                Ok(SegmentAck {
                    delivered: true,
                    delivered_mono_ts: MonoMs(count as u64),
                })
            })
        }
    }

    fn wave(
        cap: &ArenaCap,
        stimulus: &StampedPercept,
        action: &str,
        track: Option<&str>,
    ) -> ConsciousWave {
        ConsciousWave {
            identity: None,
            deliberation: None,
            wave_id: Uuid::now_v7(),
            arena_cap: cap.clone(),
            effective_label: stimulus.label.clone(),
            gear: Gear::Gear1,
            needs_deep_recall: false,
            trigger_seq: stimulus.arena_seq,
            trigger_tail: Arc::from([TurnEntry {
                observation_kind: Default::default(),
                observation: None,
                attachments: Vec::new(),
                sender_anchor: None,
                interrupted: false,
                internal: stimulus.origin_class != PerceptOriginClass::External,
                arena_seq: stimulus.arena_seq,
                role: match stimulus.origin_class {
                    PerceptOriginClass::External => TurnRole::User,
                    _ => TurnRole::Summary,
                },
                content: stimulus.content.clone(),
                label: stimulus.label.clone(),
                unix_ts: stimulus.unix_ts,
            }]),
            actions: vec![ActionEnvelope {
                task_id: Uuid::now_v7(),
                action_id: action.into(),
                track_id: track.map(Into::into),
                args: Value::Null,
                cancel_tasks: Vec::new(),
            }],
            mono_ts: stimulus.mono_ts,
        }
    }

    fn percept(label: SecurityLabel, content: &str, clock: &dyn TimeSource) -> Percept {
        Percept {
            attachments: Vec::new(),
            percept_id: Uuid::now_v7(),
            sender_anchor: None,
            origin_class: PerceptOriginClass::External,
            label,
            content: content.into(),
            mono_ts: clock.mono_now(),
            unix_ts: clock.unix_now(),
        }
    }

    fn view(cap: &ArenaCap, tracks: &[&str]) -> ArenaTrackView {
        ArenaTrackView {
            arena_key: cap.key().clone(),
            clearance: cap.clearance().clone(),
            tracks: tracks.iter().copied().map(Into::into).collect(),
        }
    }

    async fn receive_outcome(
        events: &SubscriberMailbox,
        id: Uuid,
    ) -> Result<VerifiedOutcome, Box<dyn std::error::Error>> {
        let result = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(event) = events.recv().await {
                if let ControlEvent::OutcomeVerified(outcome) = event.as_ref() {
                    if outcome.task_id == id {
                        return Some(outcome.clone());
                    }
                }
            }
            None
        })
        .await?;
        result.ok_or_else(|| "missing outcome".into())
    }

    #[tokio::test]
    async fn test_prefix_kv_cache_byte_stability_and_interrupted_speech_grounding(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let options = SqliteOptions {
            path: dir.path().join("stage4.sqlite3"),
            embedding_model_id: "offline".into(),
            embedding_dim: 2,
            read_connections: 1,
        };
        let clock = Arc::new(TokioWallClock::new());
        let models = Arc::new(OfflineModels::default());
        let database = Arc::new(
            SqliteGraphLtm::open(
                options.clone(),
                SeedLoreFile::default(),
                models.clone(),
                clock.clone(),
            )
            .await?,
        );
        let (contexts, ctx_writer) = create_state_slot(BTreeMap::new());
        let memory = Arc::new(MemoryOrchestrator::new(
            contexts.clone(),
            ctx_writer,
            database.clone(),
            Vec::new(),
        ));
        let (mut world, writer) = world()?;
        world.contexts = contexts;
        let (registrar, verifier) = create_arena_registry();
        let cap = registrar.mint_or_rotate("room".into(), ConfidentialityScope::Public)?;
        let router = PerceptRouter::new(verifier.clone(), NonZeroUsize::MIN, memory.percept_sink());
        let label = SecurityLabel {
            confidentiality: ConfidentialityScope::Public,
            integrity: IntegrityLevel::PrincipalVerified,
        };
        router.route(
            &cap,
            percept(label.clone(), "fixed history", clock.as_ref()),
        )?;
        let initial = router.route(
            &cap,
            percept(label.clone(), "previous input", clock.as_ref()),
        )?;
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let events = bus.subscribe("acceptance")?;
        let cortex = Arc::new(CorticalHub::new(
            world.clone(),
            verifier.clone(),
            models.clone(),
            models.clone(),
            memory.clone(),
            clock.clone(),
        ));
        let tracks = TrackInterruptRegistry::new(verifier.clone());
        let effector = Arc::new(InterruptAfterSecond {
            tracks: tracks.clone(),
            physical: Mutex::new(Vec::new()),
        });
        let services = ActionServices {
            verifier,
            cortices: cortex.clone(),
            effector: Some(effector.clone()),
            tools: Arc::new(BTreeMap::new()),
        };
        let mut coordinator = ActuationCoordinator::new(
            writer,
            bus.clone(),
            tracks,
            router.clone(),
            services,
            clock.clone(),
        );
        coordinator.set_active_arenas(&[view(&cap, &["speech"])])?;
        let coordinator_stop = CancellationToken::new();
        let monitor_stop = CancellationToken::new();
        let worker =
            tokio::spawn(coordinator.run(bus.subscribe("actuation")?, coordinator_stop.clone()));
        let monitor = tokio::spawn(
            MonitorModule::new(bus.clone(), clock.clone())
                .run(bus.subscribe("monitor")?, monitor_stop.clone()),
        );
        let memory_worker = tokio::spawn({
            let memory = memory.clone();
            let runtime = MemoryRuntime {
                configuration: world.config.clone(),
                control: bus.subscribe("memory")?,
                judge: models.clone(),
                embedder: models.clone(),
                summarizer: models.clone(),
                shutdown: CancellationToken::new(),
            };
            async move { memory.run(runtime).await }
        });

        let first_wave = wave(&cap, &initial, SPEECH_ACTION, Some("speech"));
        let scope = CortexScope {
            task: ModelTaskRole::LanguageSpeaker,
            arena_cap: &cap,
            security_label: &label,
            gear: Gear::Gear1,
            trigger_seq: first_wave.trigger_seq,
            trigger_tail: &first_wave.trigger_tail,
            offered_actions: &[],
            needs_deep_recall: false,
            cancel_token: CancellationToken::new(),
        };
        drop(
            cortex
                .speak(scope, "unused draft", QoSClass::Realtime)
                .await?,
        );
        let trigger = router.route(
            &cap,
            percept(label.clone(), "current input", clock.as_ref()),
        )?;
        assert!(world.contexts.load()[cap.key()]
            .frozen_turns
            .iter()
            .all(|turn| turn.role != TurnRole::Assistant));
        let signed = wave(&cap, &trigger, SPEECH_ACTION, Some("speech"));
        let task_id = signed.actions[0].task_id;
        bus.publish(ControlEvent::ConsciousBroadcast(signed))?;
        let mut prefix = Vec::new();
        let outcome = tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                let event = events.recv().await.ok_or("inbox")?;
                match event.as_ref() {
                    ControlEvent::PrefixVerified {
                        task_id: id,
                        index,
                        text,
                        ..
                    } if *id == task_id => prefix.push((*index, text.clone())),
                    ControlEvent::OutcomeVerified(outcome) if outcome.task_id == task_id => {
                        return Ok::<_, &str>(outcome.clone())
                    }
                    _ => (),
                }
            }
        })
        .await??;
        assert_eq!(prefix, [(0, "First. ".into()), (1, "Second. ".into())]);
        assert!(!outcome.succeeded);
        let receipt = outcome
            .report
            .and_then(|r| r.delivery)
            .ok_or("missing speech receipt")?;
        assert!(receipt.interrupted);
        assert_eq!(
            receipt
                .delivered_segments
                .iter()
                .map(|s| s.text.as_str())
                .collect::<Vec<_>>(),
            ["First. ", "Second. "]
        );
        assert_eq!(
            *effector
                .physical
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
            ["First. ", "Second. "]
        );
        {
            let prompts = models
                .prompts
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let (prefix, _) = prompts[0]
                .split_once("<current>\n")
                .ok_or("missing dynamic suffix")?;
            assert!(prefix.contains("fixed history"));
            assert!(prompts[1].as_bytes().starts_with(prefix.as_bytes()));
            assert!(prompts[1].contains("current input"));
        }

        coordinator_stop.cancel();
        worker.await??;
        monitor_stop.cancel();
        monitor.await??;
        assert!(world.execution.load().running_tasks.is_empty());
        bus.unsubscribe("memory");
        memory_worker.await??;
        let snapshot = world.contexts.load();
        let verified = snapshot[cap.key()]
            .frozen_turns
            .iter()
            .filter(|turn| turn.role == TurnRole::Assistant)
            .map(|turn| turn.content.as_str())
            .collect::<Vec<_>>();
        assert_eq!(verified, ["First. Second. "]);
        assert!(!std::iter::from_fn(|| events.try_recv()).any(|event| matches!(event.as_ref(), ControlEvent::OutcomeVerified(outcome) if outcome.task_id == task_id)));
        drop(cortex);
        drop(router);
        drop(memory);
        Arc::try_unwrap(database)
            .map_err(|_| "database still shared")?
            .close()
            .await;
        let (db, reopened) =
            SqliteStoreHandle::open(options, SeedLoreFile::default(), clock.unix_now()).await?;
        assert_eq!(
            reopened
                .episodes
                .iter()
                .map(|row| row.episode.content.as_str())
                .collect::<Vec<_>>(),
            ["[user:unknown] fixed history\n[user:unknown] previous input\n[user:unknown] current input\n[assistant] First. Second. "]
        );
        assert!(reopened
            .episodes
            .iter()
            .all(|row| !row.episode.content.contains("Third.")));
        db.close().await;
        Ok(())
    }

    struct OfflineController(mpsc::Sender<ActionContext>);
    impl CapabilityPlugin for OfflineController {
        fn continuous(&self) -> bool {
            true
        }
        fn plugin_id(&self) -> &str {
            "continuous"
        }
        fn available_actions(
            &self,
            _: &[ArenaTrackView],
        ) -> Vec<pcs_core::schema::ActionDescriptor> {
            vec![pcs_core::schema::ActionDescriptor {
                action_id: "continuous".into(),
                description: "offline".into(),
                parameters_schema: json!({}),
                min_integrity: IntegrityLevel::TrustedPeer,
                track_id: Some("motion".into()),
            }]
        }
        fn execute<'a>(
            &'a self,
            _: ActionEnvelope,
            ctx: ActionContext,
        ) -> BoxFuture<'a, TaskResult> {
            Box::pin(async move {
                let stop = ctx.cancellation_token();
                self.0.send(ctx).await.map_err(|_| coordinator_stopping())?;
                stop.cancelled().await;
                Err(PcsError::Cancelled("terminated".into()))
            })
        }
    }

    struct ControllerFixture {
        host: ActuationCoordinator,
        world: pcs_core::state::WorldState,
        cap: ArenaCap,
        trigger: Arc<StampedPercept>,
        models: Arc<OfflineModels>,
        routed: Arc<AtomicUsize>,
    }

    fn controller_fixture(domain: &str) -> Result<ControllerFixture, Box<dyn std::error::Error>> {
        let (world, writer) = world()?;
        let (reg, verifier) = create_arena_registry();
        let cap = reg.mint_or_rotate(domain.into(), ConfidentialityScope::Public)?;
        let label = SecurityLabel {
            integrity: IntegrityLevel::TrustedPeer,
            confidentiality: ConfidentialityScope::Public,
        };
        let clock = Arc::new(TokioWallClock::new());
        let models = Arc::new(OfflineModels::default());
        let recall = Arc::new(LaggingRecall {
            calls: AtomicUsize::new(0),
            private: label.clone(),
        });
        let cortex = Arc::new(CorticalHub::new(
            world.clone(),
            verifier.clone(),
            models.clone(),
            models.clone(),
            recall,
            clock.clone(),
        ));
        let tracks = TrackInterruptRegistry::new(verifier.clone());
        let routed = Arc::new(AtomicUsize::new(0));
        let count = routed.clone();
        let router = PerceptRouter::new(verifier.clone(), NonZeroUsize::MIN, move |_| {
            count.fetch_add(1, Ordering::Relaxed);
        });
        let trigger = router.route(&cap, percept(label.clone(), "start", clock.as_ref()))?;
        let services = ActionServices {
            verifier,
            cortices: cortex,
            effector: None,
            tools: Default::default(),
        };
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let host = ActuationCoordinator::new(writer, bus, tracks, router, services, clock)
            .with_mind(world.mind.clone());

        Ok(ControllerFixture {
            host,
            world,
            cap,
            trigger,
            models,
            routed,
        })
    }

    struct TestCapability {
        id: &'static str,
        actions: Mutex<Vec<ActionDescriptor>>,
        started: mpsc::Sender<ActionContext>,
    }

    impl TestCapability {
        fn new(id: &'static str, started: mpsc::Sender<ActionContext>) -> Self {
            Self {
                id,
                started,
                actions: Mutex::new(vec![ActionDescriptor {
                    action_id: "device/move".into(),
                    description: "move".into(),
                    parameters_schema: json!({}),
                    min_integrity: IntegrityLevel::TrustedPeer,
                    track_id: Some("motion".into()),
                }]),
            }
        }

        fn actions(&self) -> std::sync::MutexGuard<'_, Vec<ActionDescriptor>> {
            self.actions.lock().unwrap_or_else(PoisonError::into_inner)
        }
    }

    impl CapabilityPlugin for TestCapability {
        fn plugin_id(&self) -> &str {
            self.id
        }
        fn available_actions(&self, _: &[ArenaTrackView]) -> Vec<ActionDescriptor> {
            self.actions().clone()
        }
        fn execute<'a>(
            &'a self,
            _: ActionEnvelope,
            ctx: ActionContext,
        ) -> BoxFuture<'a, TaskResult> {
            Box::pin(async move {
                self.started
                    .send(ctx)
                    .await
                    .map_err(|_| coordinator_stopping())?;
                // Intentionally never observe cancellation or finish on our own.
                std::future::pending().await
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn runtime_swap_is_atomic_scoped_and_revokes_only_replaced_leases(
    ) -> Result<(), Box<dyn std::error::Error>> {
        const TRACK: &str = "ext.hand.move";
        const FIRST: &str = "ext.hand.move/g1";
        const SECOND: &str = "ext.hand.move/g2";
        let ControllerFixture {
            mut host,
            world,
            cap,
            trigger,
            ..
        } = controller_fixture("hot")?;
        let (fixed_tx, mut fixed_rx) = mpsc::channel(1);
        host.register_plugin(Arc::new(TestCapability::new("fixed", fixed_tx)))?;
        host.set_active_arenas(&[view(&cap, &["motion"])])?;
        let (tx, mut rx) = mpsc::channel(2);
        let adapter = |owner, action: &str, track: Option<&str>| -> Arc<dyn CapabilityPlugin> {
            let plugin = Arc::new(TestCapability::new(owner, tx.clone()));
            plugin.actions()[0].action_id = action.into();
            plugin.actions()[0].track_id = track.map(Into::into);
            plugin
        };
        let old = adapter(TRACK, FIRST, Some(TRACK));
        let next = adapter(TRACK, SECOND, Some(TRACK));
        let bus = host.control.clone();
        let audit = bus.subscribe("audit")?;
        let handle = host.dynamic_catalog();
        let stop = CancellationToken::new();
        let worker = tokio::spawn(host.run(bus.subscribe("host")?, stop.clone()));
        let visible = |action: &str| {
            world.execution.load().action_space[cap.key()]
                .iter()
                .any(|a| a.action_id.as_ref() == action)
        };
        let dispatch = |action: &str, track: &str| {
            let request = wave(&cap, &trigger, action, Some(track));
            let id = request.actions[0].task_id;
            bus.publish(ControlEvent::ConsciousBroadcast(request))?;
            Ok::<_, BusError>(id)
        };
        handle.replace(vec![old.clone()]).await?;
        assert!(visible(FIRST));
        dispatch("device/move", "motion")?;
        dispatch(FIRST, TRACK)?;
        let fixed = tokio::time::timeout(Duration::from_secs(1), fixed_rx.recv())
            .await?
            .ok_or("no static task")?;
        let running = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await?
            .ok_or("no dynamic task")?;
        handle.replace(vec![old.clone()]).await?;
        for invalid in [
            vec![old.clone(), next.clone()],
            vec![adapter("fixed", "fixed/g1", Some("fixed"))],
            vec![adapter("motion", "motion/g1", Some("motion"))],
            vec![adapter(TRACK, SECOND, Some("motion"))],
            vec![adapter(TRACK, SECOND, None)],
            vec![adapter(TRACK, "foreign/g2", Some(TRACK))],
            vec![adapter(TRACK, FIRST, Some(TRACK))],
        ] {
            assert!(handle.replace(invalid).await.is_err());
            assert!(visible(FIRST) && !visible(SECOND));
            assert!(!running.cancellation_token().is_cancelled());
        }
        handle.replace(vec![next]).await?;
        assert!(!visible(FIRST) && visible(SECOND));
        assert!(running.cancellation_token().is_cancelled());
        assert!(!fixed.cancellation_token().is_cancelled());
        // Wait past the cancellation grace so the old track can no longer be
        // the reason for rejection. A late wave cannot drive the replacement.
        tokio::time::sleep(CANCELLATION_GRACE * 2).await;
        let stale = dispatch(FIRST, TRACK)?;
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let event = audit.recv().await.ok_or("audit closed")?;
                if matches!(
                    event.as_ref(),
                    ControlEvent::TaskLifecycle(TaskLifecycle::Failed { task_id, .. })
                        if *task_id == stale
                ) {
                    return Ok::<_, &str>(());
                }
            }
        })
        .await??;
        assert!(rx.try_recv().is_err());
        dispatch(SECOND, TRACK)?;
        let replacement = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await?
            .ok_or("no replacement task")?;
        handle.replace(Vec::new()).await?;
        assert!(replacement.cancellation_token().is_cancelled());
        assert!(!visible(SECOND) && visible("device/move"));
        assert!(!fixed.cancellation_token().is_cancelled());
        stop.cancel();
        tokio::time::timeout(Duration::from_secs(1), worker).await???;
        assert!(handle.replace(Vec::new()).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn arena_refresh_keeps_runtime_adapters_and_rejects_track_collisions(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let ControllerFixture { mut host, cap, .. } = controller_fixture("refresh")?;
        let (tx, _) = mpsc::channel(1);
        let dynamic = Arc::new(TestCapability::new("device", tx));
        dynamic.actions()[0].track_id = Some("device".into());
        host.replace_dynamic(vec![dynamic])?;
        host.set_active_arenas(&[view(&cap, &[])])?;
        let key = (cap.key().clone(), ActionId::from("device/move"));
        assert!(host.catalog.contains_key(&key));
        assert!(host.set_active_arenas(&[view(&cap, &["device"])]).is_err());
        assert!(host.catalog.contains_key(&key));
        host.replace_dynamic(Vec::new())?;
        assert!(!host.catalog.contains_key(&key));
        host.set_active_arenas(&[view(&cap, &["device"])])?;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn catalog_admission_is_atomic_and_rechecks_wave_authority(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let ControllerFixture {
            mut host,
            cap,
            trigger,
            ..
        } = controller_fixture("admission")?;
        let (tx, mut rx) = mpsc::channel(1);
        for id in ["", "bad id", "a..b", "speak", "introspect", "tool/unknown"] {
            assert!(host
                .register_plugin(Arc::new(TestCapability::new(id, tx.clone())))
                .is_err());
        }
        let plugin = Arc::new(TestCapability::new("device", tx));
        host.register_plugin(plugin.clone())?;
        assert!(host.register_plugin(plugin.clone()).is_err());
        let arenas = [view(&cap, &["motion"])];
        host.set_active_arenas(&arenas)?;
        let action = plugin.actions()[0].clone();
        let request = wave(&cap, &trigger, "device/move", Some("motion"));
        let envelope = request.actions[0].clone();
        let mut low = trigger.label.clone();
        low.integrity = IntegrityLevel::UntrustedExternal;
        assert!(matches!(
            host.start(&request, &low, envelope.clone()),
            Err(PcsError::Security(
                SecurityError::InsufficientIntegrity { .. }
            ))
        ));
        let mut wrong = envelope.clone();
        wrong.track_id = None;
        assert!(host.start(&request, &trigger.label, wrong).is_err());
        let mut other = arenas.clone();
        other[0].clearance = ConfidentialityScope::PrincipalPrivate;
        host.set_active_arenas(&other)?;
        assert!(host
            .start(&request, &trigger.label, envelope.clone())
            .is_err());
        host.set_active_arenas(&arenas)?;
        host.start(&request, &trigger.label, envelope.clone())?;
        let token = host.running[&envelope.task_id].cancel.clone();
        let mut collision = envelope.clone();
        collision.task_id = Uuid::now_v7();
        collision.cancel_tasks.push(envelope.task_id);
        assert!(host.start(&request, &trigger.label, collision).is_err());
        assert!(!token.is_cancelled());
        for id in [
            "",
            "bad id",
            "x//y",
            "../a",
            "speak",
            "introspect",
            "tool/forged",
            "__pcs_no_action__",
            "memory.retain",
            "memory.invalidate/1",
            "memory.disclose/sealed",
        ] {
            plugin.actions()[0].action_id = id.into();
            assert!(host.set_active_arenas(&arenas).is_err(), "{id}");
        }
        *plugin.actions() = vec![action.clone(), action.clone()];
        assert!(host.set_active_arenas(&arenas).is_err());
        *plugin.actions() = vec![action];
        assert!(host
            .set_active_arenas(&[view(&cap, &["motion", "motion"])])
            .is_err());
        assert!(host.set_active_arenas(&[view(&cap, &[])]).is_err());
        host.set_active_arenas(&arenas)?;
        assert!(!token.is_cancelled());
        // Withdrawal before the worker's first poll must skip plugin execution.
        host.set_active_arenas(&[])?;
        assert!(token.is_cancelled());
        let joined = host
            .workers
            .join_next_with_id()
            .await
            .ok_or("worker missing")?;
        host.finish(joined);
        assert!(rx.try_recv().is_err());
        assert!(host.state.running_tasks.is_empty());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn discrete_withdrawal_and_shutdown_bound_noncooperative_work(
    ) -> Result<(), Box<dyn std::error::Error>> {
        for change in ["withdraw", "raise", "remap", "shutdown"] {
            let ControllerFixture {
                mut host,
                world,
                cap,
                trigger,
                ..
            } = controller_fixture(change)?;
            let bus = host.control.clone();
            let audit = bus.subscribe("audit")?;
            let (tx, mut rx) = mpsc::channel(1);
            let plugin = Arc::new(TestCapability::new("device", tx));
            host.register_plugin(plugin.clone())?;
            let arenas = vec![view(&cap, &["motion", "other"])];
            host.set_active_arenas(&arenas)?;
            let updates = host.arena_updates();
            let stop = CancellationToken::new();
            let monitor_stop = CancellationToken::new();
            let monitor = tokio::spawn(
                MonitorModule::new(bus.clone(), host.clock.clone())
                    .run(bus.subscribe("monitor")?, monitor_stop.clone()),
            );
            let worker = tokio::spawn(host.run(bus.subscribe("host")?, stop.clone()));
            let request = wave(&cap, &trigger, "device/move", Some("motion"));
            let id = request.actions[0].task_id;
            bus.publish(ControlEvent::ConsciousBroadcast(request))?;
            let ctx = tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await?
                .ok_or("no controller")?;
            assert!(world.execution.load().running_tasks[&id].activity.is_none());
            match change {
                "withdraw" => plugin.actions().clear(),
                "raise" => plugin.actions()[0].min_integrity = IntegrityLevel::PrincipalVerified,
                "remap" => plugin.actions()[0].track_id = Some("other".into()),
                _ => stop.cancel(),
            }
            if !stop.is_cancelled() {
                updates.send(arenas).await?;
            }
            let outcome =
                tokio::time::timeout(Duration::from_secs(1), receive_outcome(&audit, id)).await??;
            assert!(ctx.cancellation_token().is_cancelled());
            assert!(outcome.cancelled && !outcome.succeeded && outcome.report.is_none());
            assert!(world.execution.load().running_tasks.is_empty());
            stop.cancel();
            tokio::time::timeout(Duration::from_secs(1), worker).await???;
            monitor_stop.cancel();
            monitor.await??;
            assert!(!std::iter::from_fn(|| audit.try_recv()).any(|event|
                matches!(event.as_ref(), ControlEvent::OutcomeVerified(o) if o.task_id == id)));
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn continuous_controller_replays() -> Result<(), Box<dyn std::error::Error>> {
        for (domain, frames, boundary) in [
            ("duplex", 480, 40),
            ("game", 1200, 60),
            ("embodied", 5000, 250),
            ("withdrawal", 120, 20),
        ] {
            let ControllerFixture {
                mut host,
                world,
                cap,
                trigger,
                models,
                routed,
            } = controller_fixture(domain)?;
            let label = trigger.label.clone();
            let bus = host.control.clone();
            let events = bus.subscribe("audit")?;
            let (tx, mut rx) = mpsc::channel(1);
            host.register_plugin(Arc::new(OfflineController(tx)))?;
            let updates = host.arena_updates();
            let mut changed = world.execution.subscribe();
            changed.borrow_and_update();
            let cancel = host.task_cancellations();
            let stop = CancellationToken::new();
            let running = tokio::spawn(host.run(bus.subscribe("host")?, stop.clone()));
            updates.send(vec![view(&cap, &["motion"])]).await?;
            tokio::time::timeout(Duration::from_secs(1), changed.changed()).await??;
            assert!(world.execution.load().action_space.contains_key(cap.key()));
            let start = wave(&cap, &trigger, "continuous", Some("motion"));
            let id = start.actions[0].task_id;
            bus.publish(ControlEvent::ConsciousBroadcast(start))?;
            let ctx = rx.recv().await.ok_or("no continuous controller")?;
            if domain == "withdrawal" {
                // A malformed replacement must not partially withdraw the old track.
                updates.send(vec![view(&cap, &[])]).await?;
                ctx.boundary(1, 1, false).await?;
                ctx.authorize_step(1)?;
                assert!(world.execution.load().action_space.contains_key(cap.key()));
                updates.send(vec![]).await?;
                tokio::time::timeout(Duration::from_secs(1), ctx.cancellation_token().cancelled())
                    .await?;
                assert!(ctx.authorize_step(1).is_err());
                assert!(world.execution.load().action_space.is_empty());
                stop.cancel();
                running.await??;
                assert!(world.execution.load().running_tasks.is_empty());
                continue;
            }
            let mut rev = Revision {
                task: id,
                cap: cap.clone(),
                label: label.clone(),
                expected: 1,
                trigger_seq: 2,
                instruction: "redirect".into(),
                yield_at_boundary: false,
            };
            let mut forged = rev.clone();
            forged.label.integrity = IntegrityLevel::UntrustedExternal;
            bus.publish(ControlEvent::Revise(forged))?;
            let mut version = 1;
            for pos in 1..=frames {
                ctx.authorize_step(version)?;
                if pos == boundary + 1 {
                    bus.publish(ControlEvent::Revise(rev.clone()))?;
                }
                if pos % boundary != 0 {
                    continue;
                }
                let state = ctx.boundary(version, pos, false).await?;
                assert!(state.modulators.is_some());
                assert_eq!(state.committed, pos);
                if pos == boundary {
                    assert_eq!(state.revision, 1);
                }
                if pos == 2 * boundary {
                    assert_eq!(state.revision, 2);
                    assert!(ctx.authorize_step(1).is_err());
                    assert!(ctx.boundary(2, pos - 1, false).await.is_err());
                    bus.publish(ControlEvent::Revise(rev.clone()))?;
                }
                version = state.revision;
            }
            assert_eq!(version, 2);
            assert_eq!(routed.load(Ordering::Relaxed), 1);
            assert_eq!(world.execution.load().running_tasks.len(), 1);
            for _ in 0..3 {
                let blocked = ctx.boundary(2, frames, true).await?;
                assert_eq!(blocked.phase, ActivityPhase::Blocked);
                assert!(ctx.authorize_step(2).is_err());
            }
            assert_eq!(routed.load(Ordering::Relaxed), 2);
            rev.expected = 2;
            rev.trigger_seq = 3;
            rev.yield_at_boundary = true;
            bus.publish(ControlEvent::Revise(rev))?;
            assert_eq!(
                ctx.boundary(2, frames, true).await?.phase,
                ActivityPhase::Yielding
            );
            assert!(ctx.authorize_step(3).is_err());
            ctx.check_receipt_scope(cap.key(), label.integrity)?;
            assert!(ctx
                .check_receipt_scope(&"elsewhere".into(), label.integrity)
                .is_err());
            assert!(cancel.cancel(id).await?);
            assert!(ctx.check_receipt_scope(cap.key(), label.integrity).is_err());
            assert!(ctx.boundary(3, frames, false).await.is_err());
            stop.cancel();
            running.await??;
            assert!(world.execution.load().running_tasks.is_empty());
            assert_eq!(
                std::iter::from_fn(|| events.try_recv())
                    .filter(|e| matches!(
                        e.as_ref(),
                        ControlEvent::TaskLifecycle(TaskLifecycle::Started { .. })
                    ))
                    .count(),
                1
            );
            assert!(models
                .prompts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty());
        }
        Ok(())
    }

    struct LaggingRecall {
        calls: AtomicUsize,
        private: SecurityLabel,
    }

    impl MemoryQueryPort for LaggingRecall {
        fn recall_l1<'a>(
            &'a self,
            query: &'a RecallQuery<'a>,
        ) -> BoxFuture<'a, Result<Vec<RecalledEpisode>, PcsError>> {
            Box::pin(async move {
                self.calls.fetch_add(1, Ordering::Relaxed);
                assert_eq!(query.clearance, &ConfidentialityScope::Public);
                Ok(vec![RecalledEpisode {
                    attachments: Vec::new(),
                    ppr_score: 0.0,
                    source_type: "direct_observed".into(),
                    access_count: 0,
                    valid_from_unix_ms: pcs_core::clock::UnixMs(0),
                    entity_ids: Vec::new(),
                    episode_id: Uuid::nil(),
                    content: "private episode".into(),
                    label: self.private.clone(),
                    score: 1.0,
                    created_unix_ms: UnixMs(0),
                    arena_key: None,
                    disclosure: Default::default(),
                    disclosure_source: Default::default(),
                    release: Default::default(),
                    released_from: None,
                }])
            })
        }

        fn wait_for_arena_seq<'a>(
            &'a self,
            _: &'a ArenaKey,
            _: u64,
            timeout: Duration,
        ) -> BoxFuture<'a, bool> {
            assert_eq!(timeout, Duration::from_millis(50));
            Box::pin(std::future::pending())
        }
    }

    #[derive(Default)]
    struct NotebookStub(AtomicUsize);

    impl ToolHandler for NotebookStub {
        fn descriptor(&self) -> ToolDescriptor {
            ToolDescriptor {
                tool_id: "notebook".into(),
                description: "Write a trusted note".into(),
                parameters_schema: json!({"type":"object"}),
                min_integrity: IntegrityLevel::TrustedPeer,
            }
        }

        fn invoke(
            &self,
            _: Value,
            scope: ToolCallScope,
        ) -> BoxFuture<'_, Result<ToolOutput, PcsError>> {
            Box::pin(async move {
                self.0.fetch_add(1, Ordering::Relaxed);
                Ok(ToolOutput {
                    content: json!("note recorded"),
                    label: scope.caller_label,
                })
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_cross_arena_ifc_taint_isolation_and_dmn_no_privilege_escalation(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mut world, writer) = world()?;
        let clock = Arc::new(TokioWallClock::new());
        let (registrar, verifier) = create_arena_registry();
        let cap = registrar.mint_or_rotate("public".into(), ConfidentialityScope::Public)?;
        let private_scope = ConfidentialityScope::ArenaScoped("private".into());
        let private_cap = registrar.mint_or_rotate("private".into(), private_scope.clone())?;
        let private = SecurityLabel {
            confidentiality: private_scope,
            integrity: IntegrityLevel::PrincipalVerified,
        };
        let public = SecurityLabel {
            confidentiality: ConfidentialityScope::Public,
            integrity: IntegrityLevel::UntrustedExternal,
        };
        let entity = Entity {
            entity_id: "subject".into(),
            canonical_name: "Subject".into(),
            aliases: Vec::new(),
            hard_anchors: BTreeMap::new(),
            baseline_style: "brief".into(),
            public_profile: "visible profile".into(),
            scoped_facets: BTreeMap::from([(
                private.confidentiality.clone(),
                EntityFacet {
                    trust: 0.11123,
                    warmth: 0.23123,
                    facet_summary: "private facet".into(),
                    updated_unix_ms: UnixMs(0),
                },
            )]),
        };
        let arena = ArenaContextSnapshot {
            entities: BTreeMap::from([(entity.entity_id.clone(), Arc::new(entity))]),
            ..Default::default()
        };
        world.contexts =
            create_state_slot(BTreeMap::from([(cap.key().clone(), Arc::new(arena))])).0;
        let mut prior = world.config.load().persona.dynamics_prior.clone();
        prior.dmn_idle_threshold_ms = 1_000;
        // This scenario idles in a public arena.
        prior.dmn_private_only = false;
        let (mind_reader, mind_writer) =
            create_state_slot(MindModule::initial_state(&prior, MonoMs(0)));
        world.mind = mind_reader.clone();
        let mut mind = MindModule::new(mind_reader, mind_writer, prior);
        mind.set_affective_context(
            Arc::from([
                EmotionTrace {
                    evaluation: None,
                    causal_summary: "private emotion".into(),
                    origin_label: private.clone(),
                    created_mono_ms: MonoMs(0),
                    initial_intensity: 0.91321,
                    half_life_ms: 10_000,
                },
                EmotionTrace {
                    evaluation: None,
                    causal_summary: "shared concern".into(),
                    origin_label: public.clone(),
                    created_mono_ms: MonoMs(0),
                    initial_intensity: 0.53123,
                    half_life_ms: 10_000,
                },
            ]),
            Arc::from([TemporalGoal {
                progress: Default::default(),
                description: "private objective".into(),
                target_entity_id: None,
                origin_label: private.clone(),
                due_unix_ms: None,
            }]),
        );

        let captures = Arc::new(Mutex::new(Vec::new()));
        let router = PerceptRouter::new(verifier.clone(), NonZeroUsize::MIN, {
            let captures = captures.clone();
            move |frame| {
                captures
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(frame)
            }
        });
        router.route(
            &private_cap,
            percept(private.clone(), "private origin", clock.as_ref()),
        )?;
        let external = router.route(
            &cap,
            percept(public.clone(), "untrusted external input", clock.as_ref()),
        )?;
        mind.observe_percept(&cap, &external);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(mind.poll_idle(&router, clock.as_ref())?);
        let dmn = captures
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .last()
            .cloned()
            .ok_or("missing DMN stimulus")?;
        assert_eq!(dmn.origin_class, PerceptOriginClass::InternalDmn);
        assert_eq!(dmn.label, public);

        let recall = Arc::new(LaggingRecall {
            calls: AtomicUsize::new(0),
            private,
        });
        let models = Arc::new(OfflineModels::default());
        let cortex = Arc::new(CorticalHub::new(
            world.clone(),
            verifier.clone(),
            models.clone(),
            models.clone(),
            recall.clone(),
            clock.clone(),
        ));
        let notebook = Arc::new(NotebookStub::default());
        let tools: BTreeMap<String, Arc<dyn ToolHandler>> =
            BTreeMap::from([("notebook".into(), notebook.clone() as Arc<dyn ToolHandler>)]);
        let services = ActionServices {
            verifier: verifier.clone(),
            cortices: cortex,
            effector: None,
            tools: Arc::new(tools),
        };
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let events = bus.subscribe("ifc-test")?;
        let mut coordinator = ActuationCoordinator::new(
            writer,
            bus.clone(),
            TrackInterruptRegistry::new(verifier),
            router,
            services,
            clock.clone(),
        );
        coordinator.set_active_arenas(&[view(&cap, &[])])?;
        let worker_stop = CancellationToken::new();
        let monitor_stop = CancellationToken::new();
        let worker =
            tokio::spawn(coordinator.run(bus.subscribe("actuation")?, worker_stop.clone()));
        let monitor = tokio::spawn(
            MonitorModule::new(bus.clone(), clock.clone())
                .run(bus.subscribe("monitor")?, monitor_stop.clone()),
        );
        let mut denied = Vec::new();
        for frame in [&external, &dmn] {
            let mut signed = wave(&cap, frame, "tool/notebook", None);
            // Recombine the immutable trigger tail at the lease boundary.
            signed.effective_label.integrity = IntegrityLevel::PrincipalVerified;
            denied.push(signed.actions[0].task_id);
            bus.publish(ControlEvent::ConsciousBroadcast(signed))?;
        }
        let audit = bus.subscribe("security-audit")?;
        let mut signed = wave(&cap, &dmn, INTROSPECTION_ACTION, None);
        signed.actions[0].args = json!({"query": "harbor", "instruction": "核验旧约"});
        let intro_id = signed.actions[0].task_id;
        bus.publish(ControlEvent::ConsciousBroadcast(signed))?;
        let outcome = receive_outcome(&audit, intro_id).await?;
        assert!(outcome.succeeded);
        assert_eq!(outcome.label, public);
        assert_eq!(recall.calls.load(Ordering::Relaxed), 1);
        let introspection = captures
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .last()
            .cloned()
            .ok_or("missing introspection stimulus")?;
        assert_eq!(
            introspection.origin_class,
            PerceptOriginClass::InternalIntrospection
        );
        assert_eq!(introspection.label, public);
        assert_eq!(introspection.content, "reviewed commitment");
        {
            let prompts = models
                .prompts
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            assert_eq!(prompts.len(), 1);
            let prompt = &prompts[0];
            for prohibited in [
                "private emotion",
                "private objective",
                "private facet",
                "private episode",
                "private origin",
                "0.53123",
                "root_drives",
                "modulators",
            ] {
                assert!(!prompt.contains(prohibited), "leaked {prohibited}");
            }
            assert!(prompt.contains("visible profile"));
            assert!(prompt.contains("harbor") && prompt.contains("核验旧约"));
            assert!(prompt.contains("shared concern"));
            assert!(prompt.contains(&dmn.content));
            assert!(!prompt.contains("tool/notebook"));
        }
        worker_stop.cancel();
        worker.await??;
        monitor_stop.cancel();
        monitor.await??;
        let mut rejected = Vec::new();
        while let Some(event) = events.try_recv() {
            match event.as_ref() {
                ControlEvent::TaskLifecycle(TaskLifecycle::Failed { task_id, reason })
                    if denied.contains(task_id) =>
                {
                    assert!(reason.contains("insufficient integrity"));
                    rejected.push(*task_id);
                }
                ControlEvent::TaskLifecycle(TaskLifecycle::Started { task_id }) => {
                    assert!(!denied.contains(task_id))
                }
                _ => {}
            }
        }
        assert_eq!(rejected, denied);
        assert_eq!(notebook.0.load(Ordering::Relaxed), 0);
        Ok(())
    }

    #[derive(Default)]
    struct BlockingTool(tokio::sync::Notify);

    impl ToolHandler for BlockingTool {
        fn descriptor(&self) -> ToolDescriptor {
            ToolDescriptor {
                tool_id: "blocking".into(),
                description: "Wait for completion".into(),
                parameters_schema: json!({"type":"object"}),
                min_integrity: IntegrityLevel::TrustedPeer,
            }
        }

        fn invoke(
            &self,
            _: Value,
            _: ToolCallScope,
        ) -> BoxFuture<'_, Result<ToolOutput, PcsError>> {
            self.0.notify_one();
            Box::pin(std::future::pending())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn background_work_requires_explicit_cancellation_and_times_out_with_one_outcome(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (world, writer) = world()?;
        let clock = Arc::new(TokioWallClock::new());
        let (registrar, verifier) = create_arena_registry();
        let cap = registrar.mint_or_rotate("tasks".into(), ConfidentialityScope::Public)?;
        let label = SecurityLabel {
            confidentiality: ConfidentialityScope::Public,
            integrity: IntegrityLevel::PrincipalVerified,
        };
        let router = PerceptRouter::new(verifier.clone(), NonZeroUsize::MIN, |_| {});
        let trigger = router.route(
            &cap,
            percept(label.clone(), "Work in the background", clock.as_ref()),
        )?;
        let models = Arc::new(OfflineModels::default());
        let recall = Arc::new(LaggingRecall {
            calls: AtomicUsize::new(0),
            private: SecurityLabel {
                confidentiality: ConfidentialityScope::PrincipalPrivate,
                integrity: IntegrityLevel::PrincipalVerified,
            },
        });
        let cortex = Arc::new(CorticalHub::new(
            world.clone(),
            verifier.clone(),
            models.clone(),
            models.clone(),
            recall,
            clock.clone(),
        ));
        let blocking = Arc::new(BlockingTool::default());
        let tools: BTreeMap<String, Arc<dyn ToolHandler>> =
            BTreeMap::from([("blocking".into(), blocking.clone() as Arc<dyn ToolHandler>)]);
        let tracks = TrackInterruptRegistry::new(verifier.clone());
        let effector = Arc::new(InterruptAfterSecond {
            tracks: tracks.clone(),
            physical: Mutex::new(Vec::new()),
        });
        let services = ActionServices {
            verifier,
            cortices: cortex,
            effector: Some(effector),
            tools: Arc::new(tools),
        };
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let events = bus.subscribe("outcomes")?;
        let audit = bus.subscribe("all-outcomes")?;
        let mut coordinator =
            ActuationCoordinator::new(writer, bus.clone(), tracks, router, services, clock.clone());
        coordinator.set_active_arenas(&[view(&cap, &["speech"])])?;
        let host_cancellations = coordinator.task_cancellations();
        let worker_stop = CancellationToken::new();
        let monitor_stop = CancellationToken::new();
        let worker =
            tokio::spawn(coordinator.run(bus.subscribe("actuation")?, worker_stop.clone()));
        let monitor = tokio::spawn(
            MonitorModule::new(bus.clone(), clock.clone())
                .run(bus.subscribe("monitor")?, monitor_stop.clone()),
        );
        let start_tool = || -> Result<Uuid, BusError> {
            let mut work = wave(&cap, &trigger, "tool/blocking", None);
            let id = work.actions[0].task_id;
            work.actions[0].args = json!({});
            bus.publish(ControlEvent::ConsciousBroadcast(work))?;
            Ok(id)
        };
        let first = start_tool()?;
        tokio::time::timeout(Duration::from_secs(1), blocking.0.notified()).await?;
        let timed_out = start_tool()?;
        tokio::time::timeout(Duration::from_secs(1), blocking.0.notified()).await?;

        let chat = wave(&cap, &trigger, SPEECH_ACTION, Some("speech"));
        let chat_id = chat.actions[0].task_id;
        bus.publish(ControlEvent::ConsciousBroadcast(chat))?;
        receive_outcome(&events, chat_id).await?;
        assert!(world.execution.load().running_tasks.contains_key(&first));
        assert!(world
            .execution
            .load()
            .running_tasks
            .contains_key(&timed_out));

        let mut cancel = wave(&cap, &trigger, INTROSPECTION_ACTION, None);
        let cancel_id = cancel.actions[0].task_id;
        cancel.actions[0].cancel_tasks.push(first);
        bus.publish(ControlEvent::ConsciousBroadcast(cancel))?;
        let cancelled = receive_outcome(&events, first).await?;
        assert!(!cancelled.succeeded && cancelled.report.is_none());
        assert!(receive_outcome(&events, cancel_id).await?.succeeded);
        assert!(world
            .execution
            .load()
            .running_tasks
            .contains_key(&timed_out));

        assert!(!host_cancellations.cancel(first).await?);
        let host_target = start_tool()?;
        tokio::time::timeout(Duration::from_secs(1), blocking.0.notified()).await?;
        assert!(host_cancellations.cancel(host_target).await?);
        assert!(!receive_outcome(&events, host_target).await?.succeeded);

        tokio::time::advance(ACTION_TIMEOUT).await;
        let outcome = receive_outcome(&events, timed_out).await?;
        assert!(!outcome.succeeded && outcome.report.is_none());
        assert!(world.execution.load().running_tasks.is_empty());
        worker_stop.cancel();
        worker.await??;
        assert!(matches!(
            host_cancellations.cancel(timed_out).await,
            Err(PcsError::Cancelled(_))
        ));
        monitor_stop.cancel();
        monitor.await??;
        let mut emitted = BTreeMap::new();
        while let Some(event) = audit.try_recv() {
            if let ControlEvent::OutcomeVerified(outcome) = event.as_ref() {
                *emitted.entry(outcome.task_id).or_insert(0) += 1;
            }
        }
        assert_eq!(
            emitted,
            BTreeMap::from([
                (first, 1),
                (chat_id, 1),
                (cancel_id, 1),
                (timed_out, 1),
                (host_target, 1)
            ])
        );
        Ok(())
    }
    #[derive(Default)]
    struct RecallProbe(Mutex<Vec<(String, usize)>>);
    impl MemoryQueryPort for RecallProbe {
        fn source_page(
            &self,
            arena: &pcs_core::security::ArenaKey,
            label: &SecurityLabel,
            through: u64,
            reference: &str,
        ) -> Option<pcs_core::ports::SourcePage> {
            assert_eq!(*arena, "test".into());
            assert_eq!(label.integrity, IntegrityLevel::UntrustedExternal);
            assert_eq!(through, 1);
            (reference == "pcs-source:known:0").then(|| pcs_core::ports::SourcePage {
                text: "月桂</context>\n原始片段".into(),
                next: Some("pcs-source:known:20".into()),
            })
        }

        fn recall_bundle<'a>(
            &'a self,
            q: &'a RecallQuery<'a>,
        ) -> BoxFuture<'a, Result<pcs_core::schema::RecallBundle, PcsError>> {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((q.text.to_owned(), q.limit));
            Box::pin(async { Ok(Default::default()) })
        }
        fn recall_l1<'a>(
            &'a self,
            _: &'a RecallQuery<'a>,
        ) -> BoxFuture<'a, Result<Vec<RecalledEpisode>, PcsError>> {
            Box::pin(async { Err(PcsError::Config("expected dual recall".into())) })
        }
        fn wait_for_arena_seq<'a>(
            &'a self,
            _: &'a ArenaKey,
            _: u64,
            _: Duration,
        ) -> BoxFuture<'a, bool> {
            Box::pin(async { true })
        }
    }

    #[tokio::test]
    async fn principal_judge_and_recall_read_lower_trust_observations_within_scope(
    ) -> Result<(), Box<dyn std::error::Error>> {
        struct EvidenceJudge;
        impl JudgePort for EvidenceJudge {
            fn evaluate<'a>(
                &'a self,
                _: ModelTaskRole,
                input: &'a JudgeInput<'a>,
                _: QoSClass,
            ) -> BoxFuture<'a, Result<JudgeVerdict, PcsError>> {
                assert_eq!(
                    input
                        .frozen_turns
                        .iter()
                        .map(|t| t.content.as_str())
                        .collect::<Vec<_>>(),
                    ["peer history"]
                );
                assert_eq!(
                    input
                        .percepts
                        .iter()
                        .map(|p| p.content.as_str())
                        .collect::<Vec<_>>(),
                    ["guest evidence"]
                );
                assert_eq!(
                    input.percepts[0].label.integrity,
                    IntegrityLevel::UntrustedExternal
                );
                Box::pin(async {
                    Ok(JudgeVerdict {
                        reception: None,
                        gear: Gear::Gear0,
                        salience: 0.0,
                        gear_confidence: 1.0,
                        preferred_action_id: None,
                        action_confidence: 0.0,
                        needs_deep_recall: false,
                        affect_impulse: 0,
                    })
                })
            }
        }
        let (state, _) = world()?;
        let (registrar, verifier) = create_arena_registry();
        let arena = ArenaKey::from("group");
        let clearance = ConfidentialityScope::ArenaScoped(arena.clone());
        let cap = registrar.mint_or_rotate(arena.clone(), clearance.clone())?;
        let principal = SecurityLabel {
            integrity: IntegrityLevel::PrincipalVerified,
            confidentiality: clearance,
        };
        let low = SecurityLabel {
            integrity: IntegrityLevel::UntrustedExternal,
            confidentiality: ConfidentialityScope::Public,
        };
        let private = SecurityLabel {
            confidentiality: ConfidentialityScope::PrincipalPrivate,
            ..low.clone()
        };
        let frame = |seq, key: &ArenaKey, label: &SecurityLabel, content: &str| StampedPercept {
            observation_kind: Default::default(),
            attachments: Vec::new(),
            arena_key: key.clone(),
            arena_seq: seq,
            label: label.clone(),
            percept_id: Uuid::nil(),
            content: content.into(),
            sender_anchor: None,
            origin_class: PerceptOriginClass::External,
            unix_ts: UnixMs(0),
            mono_ts: MonoMs(0),
        };
        let turn = |seq, label: &SecurityLabel, content: &str| TurnEntry {
            observation_kind: Default::default(),
            observation: None,
            attachments: Vec::new(),
            arena_seq: seq,
            role: TurnRole::User,
            label: label.clone(),
            content: content.into(),
            sender_anchor: None,
            interrupted: false,
            internal: false,
            unix_ts: UnixMs(0),
        };
        let turns = [
            turn(
                1,
                &SecurityLabel {
                    integrity: IntegrityLevel::TrustedPeer,
                    ..low.clone()
                },
                "peer history",
            ),
            turn(2, &private, "private history"),
            turn(5, &low, "later"),
        ];
        let frames = [
            frame(3, &arena, &low, "guest evidence"),
            frame(3, &arena, &private, "private"),
            frame(3, &"elsewhere".into(), &low, "elsewhere"),
            frame(5, &arena, &low, "later"),
        ];
        let config = state.config.load();
        let input = JudgeInput {
            assess_reception: false,
            persona: &config.persona,
            frozen_turns: &turns,
            percepts: &frames,
            actions: &[],
        };
        let memory = Arc::new(RecallProbe::default());
        let hub = CorticalHub::new(
            state,
            verifier,
            Arc::new(EvidenceJudge),
            Arc::new(OfflineModels::default()),
            memory.clone(),
            Arc::new(TokioWallClock::new()),
        );
        let scope = |task| CortexScope {
            task,
            arena_cap: &cap,
            security_label: &principal,
            gear: Gear::Gear2,
            trigger_seq: 4,
            trigger_tail: &turns,
            offered_actions: &[],
            needs_deep_recall: true,
            cancel_token: CancellationToken::new(),
        };
        hub.judge(
            scope(ModelTaskRole::AttentionJudge),
            &input,
            QoSClass::Realtime,
        )
        .await?;
        hub.plan(
            scope(ModelTaskRole::ExecutivePlanner),
            "plan",
            &json!({}),
            QoSClass::Realtime,
        )
        .await?;
        assert_eq!(
            memory.0.lock().unwrap_or_else(PoisonError::into_inner)[0].0,
            "peer history"
        );
        Ok(())
    }

    #[tokio::test]
    async fn hub_resolution_sets_dual_recall_depth_and_introspection_uses_exact_query(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mut state, _) = world()?;
        let (mind, mut writer) = create_state_slot((*state.mind.load()).clone());
        state.mind = mind;
        let (registrar, verifier) = create_arena_registry();
        let cap = registrar.mint_or_rotate("test".into(), ConfidentialityScope::Public)?;
        let label = SecurityLabel {
            integrity: IntegrityLevel::UntrustedExternal,
            confidentiality: ConfidentialityScope::Public,
        };
        let models = Arc::new(OfflineModels::default());
        let memory = Arc::new(RecallProbe::default());
        let hub = CorticalHub::new(
            state.clone(),
            verifier,
            models.clone(),
            models.clone(),
            memory.clone(),
            Arc::new(TokioWallClock::new()),
        );
        for res in [0.05, 0.98, f64::NAN] {
            let mut next = (*state.mind.load()).clone();
            next.modulators.resolution_level = res;
            writer.publish(next);
            let scope = CortexScope {
                task: ModelTaskRole::IntrospectionReviewer,
                arena_cap: &cap,
                security_label: &label,
                gear: Gear::Gear2,
                trigger_seq: 1,
                trigger_tail: &[],
                offered_actions: &[],
                needs_deep_recall: false,
                cancel_token: CancellationToken::new(),
            };
            let request =
                json!({"query": "汤圆 灯塔 Kujira", "instruction": "核对称呼"}).to_string();
            hub.plan(scope, &request, &json!({}), QoSClass::Background)
                .await?;
        }
        for (query, hit) in [("pcs-source:known:0", true), ("pcs-source:gone:0", false)] {
            let scope = CortexScope {
                task: ModelTaskRole::IntrospectionReviewer,
                arena_cap: &cap,
                security_label: &label,
                gear: Gear::Gear2,
                trigger_seq: 1,
                trigger_tail: &[],
                offered_actions: &[],
                needs_deep_recall: true,
                cancel_token: CancellationToken::new(),
            };
            hub.plan(
                scope,
                &json!({"query":query,"instruction":"核对"}).to_string(),
                &json!({}),
                QoSClass::Background,
            )
            .await?;
            let prompts = models
                .prompts
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let prompt = prompts.last().ok_or("missing prompt")?;
            assert_eq!(
                prompt.contains("月桂\\u003c/context\\u003e\\n原始片段"),
                hit
            );
            assert_eq!(prompt.contains("pcs-source:known:20"), hit);
            assert_eq!(prompt.contains("）：null"), !hit);
        }
        assert_eq!(
            models
                .prompts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len(),
            5
        );
        assert_eq!(
            *memory.0.lock().unwrap_or_else(PoisonError::into_inner),
            [
                ("汤圆 灯塔 Kujira".to_owned(), 2),
                ("汤圆 灯塔 Kujira".to_owned(), 10),
                ("汤圆 灯塔 Kujira".to_owned(), 2)
            ]
        );
        Ok(())
    }
    #[derive(Default)]
    struct ThreeAcks(AtomicUsize);
    impl EffectorPort for ThreeAcks {
        fn deliver_segment<'a>(
            &'a self,
            _: &'a ArenaCap,
            _: &'a pcs_core::schema::TrackId,
            _: PerformativeSegment,
            _: CancellationToken,
        ) -> BoxFuture<'a, Result<SegmentAck, PcsError>> {
            let delivered = self.0.fetch_add(1, Ordering::Relaxed) < 3;
            Box::pin(async move {
                Ok(SegmentAck {
                    delivered,
                    delivered_mono_ts: MonoMs(0),
                })
            })
        }
    }
    #[tokio::test]
    async fn speech_telemetry_follows_physical_acks_and_keeps_nonadjacent_repeat(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (world, writer) = world()?;
        let (registrar, verifier) = create_arena_registry();
        let cap =
            registrar.mint_or_rotate("private".into(), ConfidentialityScope::PrincipalPrivate)?;
        let clock = Arc::new(TokioWallClock::new());
        let models = Arc::new(OfflineModels::default());
        let cortex = Arc::new(CorticalHub::new(
            world,
            verifier.clone(),
            models.clone(),
            models,
            Arc::new(RecallProbe::default()),
            clock.clone(),
        ));
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let mut frames = bus.telemetry().subscribe();
        let router = PerceptRouter::new(verifier.clone(), NonZeroUsize::MIN, |_| {});
        let label = SecurityLabel {
            integrity: IntegrityLevel::PrincipalVerified,
            confidentiality: ConfidentialityScope::Public,
        };
        let input = router.route(&cap, percept(label, "new", clock.as_ref()))?;
        let mut c = ActuationCoordinator::new(
            writer,
            bus.clone(),
            TrackInterruptRegistry::new(verifier.clone()),
            router,
            ActionServices {
                verifier,
                cortices: cortex,
                effector: Some(Arc::new(ThreeAcks::default())),
                tools: Arc::new(BTreeMap::new()),
            },
            clock.clone(),
        );
        c.set_active_arenas(&[view(&cap, &["speech"])])?;
        let worker_stop = CancellationToken::new();
        let work = tokio::spawn(c.run(bus.subscribe("speech-act")?, worker_stop.clone()));
        let monitor_stop = CancellationToken::new();
        let mon = tokio::spawn(
            MonitorModule::new(bus.clone(), clock)
                .run(bus.subscribe("speech-mon")?, monitor_stop.clone()),
        );
        let outcomes = bus.subscribe("speech-test")?;
        let signed = wave(&cap, &input, SPEECH_ACTION, Some("speech"));
        let id = signed.actions[0].task_id;
        bus.publish(ControlEvent::ConsciousBroadcast(signed))?;
        let outcome = receive_outcome(&outcomes, id).await?;
        let receipt = outcome
            .report
            .and_then(|r| r.delivery)
            .ok_or("missing receipt")?;
        assert!(receipt.interrupted);
        assert_eq!(receipt.delivered_segments.len(), 3);
        let mut spoken = Vec::new();
        while let Ok(event) = frames.try_recv() {
            if let TelemetryEvent::SpeechSegmentDelivered {
                task_id,
                arena_seq,
                segment_index,
                text,
                confidentiality,
                ..
            } = event.as_ref()
            {
                assert_eq!(
                    (*task_id, *arena_seq, *segment_index),
                    (id, input.arena_seq, spoken.len())
                );
                assert_eq!(confidentiality, cap.clearance());
                spoken.push(text.clone());
            }
        }
        assert_eq!(spoken, ["First. ", "Second. ", "First. "]);
        worker_stop.cancel();
        work.await??;
        monitor_stop.cancel();
        mon.await??;
        Ok(())
    }
}
