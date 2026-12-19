//! Sole signer of conscious broadcasts over verified, scoped action proposals.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
    time::Duration,
};

use pcs_core::{
    agency::{Deliberation, Reflection},
    bus::{ControlEvent, ReliableControlBus},
    clock::TimeSource,
    error::{PcsError, SecurityError},
    ports::{CortexScope, CorticesPort},
    practice::Method,
    schema::{ActionDescriptor, ActionEnvelope, ActionId, ConsciousWave, Gear, ModelTaskRole},
    security::{ArenaVerifier, IntegrityLevel},
    state::WorldState,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::attention::FocusedStimulus;

pub(crate) const INTROSPECTION_ACTION: &str = "introspect";
const MAX_ACTIONS: usize = 8;
const PLANNING_TIMEOUT: Duration = Duration::from_secs(30);

/// Give versioned discrete methods short names in a single proposal. Reserve
/// concrete names first, including those of unrelated static capabilities.
/// The mapping and the offered slice die with this decision. The executor,
/// history, learning and fast judge only ever see concrete IDs.
fn name_methods(
    catalog: &mut Cow<'_, [ActionDescriptor]>,
    methods: &BTreeMap<ActionId, Method>,
) -> BTreeMap<ActionId, ActionId> {
    // Stable names (including tools with practice history of their own)
    // carry useful meaning. Don't clone or rename those catalogues.
    let transient = |action: &ActionDescriptor| {
        methods
            .get(&action.action_id)
            .is_some_and(|m| m.identity.as_ref() != action.action_id.as_ref())
    };
    if !catalog.iter().any(transient) {
        return BTreeMap::new();
    }
    let reserved: BTreeSet<_> = catalog.iter().map(|a| a.action_id.clone()).collect();
    let mut bindings = BTreeMap::new();
    let mut next = 0usize;
    for action in catalog.to_mut() {
        if transient(action) {
            let local = loop {
                next += 1;
                let name = ActionId(format!("@{next}").into());
                if !reserved.contains(&name) {
                    break name;
                }
            };
            let concrete = std::mem::replace(&mut action.action_id, local.clone());
            bindings.insert(local, concrete);
        }
    }
    bindings
}

#[derive(Deserialize)]
struct Plan {
    #[serde(skip)]
    identity: Option<pcs_core::agency::IdentityEvidence>,
    actions: Vec<PlannedAction>,
    #[serde(default)]
    thought: Option<Value>,
}

#[derive(Deserialize)]
struct PlannedAction {
    action_id: ActionId,
    #[serde(default)]
    args: Value,
    #[serde(default)]
    cancel_tasks: Vec<Uuid>,
}

/// A second look at a particular experience is a decision about investment.
/// A plan for effectors can only be prepared at a subsequent opportunity.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Appraisal {
    adopt: bool,
    reason: String,
    purpose: Option<String>,
    stop_when: Option<String>,
}

impl Appraisal {
    fn question() -> (String, Value) {
        let schema = json!({
            "type":"object", "additionalProperties":false,
            "required":["adopt","reason"], "properties":{
                "adopt":{"type":"boolean"}, "reason":{"type":"string"},
                "purpose":{"type":"string"}, "stop_when":{"type":"string"}
            }
        });
        ("这件事又浮上心头。现在只决定我自己还愿不愿为它再花一次心力。先前的想法可能有误，记下、说过和真正办到各不相同。结合后来的结果，写出具体依据 reason。若还有我想促成或弄清的变化，且值得继续，填 adopt=true、我的目的 purpose 和能让我停下来的事实 stop_when。否则只填 adopt=false 和 reason。此刻不执行任何行动。".into(),schema)
    }

    fn resolve(value: Value, subject: &pcs_core::agency::Concern) -> Result<Plan, PcsError> {
        let invalid = || PcsError::Inference {
            message: "invalid executive appraisal".into(),
            retriable: false,
        };
        let answer: Self = serde_json::from_value(value).map_err(|_| invalid())?;
        if answer.adopt != answer.purpose.is_some() || answer.adopt != answer.stop_when.is_some() {
            return Err(invalid());
        }
        // Topic and need come from the original scoped observation. The
        // planner cannot grant itself evidence, another subject or an action.
        Ok(Plan {
            identity: None,
            actions: Vec::new(),
            thought: Some(json!({
                "topic":subject.topic, "need":subject.need, "note":answer.reason,
                "pursue":answer.purpose, "until":answer.stop_when
            })),
        })
    }
}

fn action_question(
    stimulus: &FocusedStimulus,
    label: &pcs_core::security::SecurityLabel,
    catalog: &[ActionDescriptor],
    initial: &pcs_core::schema::ExecutionState,
    can_reflect: bool,
) -> (String, Value) {
    let listed = catalog
        .iter()
        .map(|a| a.action_id.as_ref())
        .collect::<Vec<_>>();
    let mut schema = json!({
        "type":"object", "required":["actions"],
        "properties":{"actions":{"type":"array","maxItems":MAX_ACTIONS,"items":{
            "type":"object","required":["action_id"],"properties":{
                "action_id":{"enum":listed},"args":{"description":"speak 动作填写 instruction，写明意图、语气与要点。"},"cancel_tasks":{"type":"array","items":{"type":"string"}}
            }
        }}}
    });
    if catalog.is_empty() {
        schema["properties"]["actions"] = json!({"type":"array","maxItems":0});
    }
    if can_reflect {
        schema["properties"]["thought"] = json!({
            "type":"object", "required":["topic","note","need"],
            "properties":{
                "topic":{"type":"string"}, "note":{"type":"string"},
                "need":{"enum":["energy","certainty","competence","affiliation"]},
                "lean":{"enum":["approach","open","avoid"]},
                "pursue":{"type":"string"},"until":{"type":"string"},
                "revisit_seconds":{"type":"integer","minimum":1,"maximum":2592000},
                "release":{"type":"object","required":["goal","revision"],"properties":{
                    "goal":{"type":"string"},"revision":{"type":"integer"}
                }}
            }
        });
    }
    let mut instruction = String::from(if can_reflect {
        "把现在和以后分开。actions 会立即执行，发言也算行动。只想一想或等待时 actions 为空。取消须输入明确点名任务 ID。\n值得留意才附 thought：短主题 topic、我的想法 note、相关需要 need（energy、certainty、competence、affiliation 四选一）和倾向 lean（approach、open、avoid 三选一）。若我决定以后接着做，在 thought 写我的目的 pursue 与可停止的条件 until。下一次机会在将来才出现时，用 revisit_seconds 记下还要等多少秒。仅放下已有自选目的时填 release。外界的要求不自动成为我的目的。"
    } else {
        "以自身视角衡量观察、意愿与已有承诺，可以保持安静。选择 speak 时在 args.instruction 写明意图、语气与要点。仅当输入明确点名任务 ID 时取消该任务。"
    });
    for (id, s) in initial.activities(stimulus.arena_cap.key(), label) {
        instruction.push_str(&format!(
                "\n正在执行 {}，状态 {:?}，已经执行到 {}，原意图 {:?}。沿用则不发动作。调整则选同动作并写新 instruction，自然结束用 yield_at_boundary=true。",
                id,s.phase,s.committed,s.instruction
            ));
    }
    (instruction, schema)
}

pub struct ExecutiveEngine {
    projections: crate::cortices::projection::ActivityViews,
    world: WorldState,
    verifier: ArenaVerifier,
    cortices: Arc<dyn CorticesPort>,
    control: ReliableControlBus,
    clock: Arc<dyn TimeSource>,
}

impl ExecutiveEngine {
    pub fn new(
        world: WorldState,
        verifier: ArenaVerifier,
        cortices: Arc<dyn CorticesPort>,
        control: ReliableControlBus,
        clock: Arc<dyn TimeSource>,
    ) -> Self {
        Self {
            projections: Default::default(),
            world,
            verifier,
            cortices,
            control,
            clock,
        }
    }

    pub fn with_projections(mut self, views: crate::cortices::projection::ActivityViews) -> Self {
        self.projections = views;
        self
    }

    pub async fn dispatch(
        &self,
        stimulus: FocusedStimulus,
        cancel: &CancellationToken,
    ) -> Result<Option<ConsciousWave>, PcsError> {
        let Some(wave) = self.decide(stimulus, cancel).await? else {
            return Ok(None);
        };
        self.control
            .publish(ControlEvent::ConsciousBroadcast(wave.clone()))?;
        Ok(Some(wave))
    }

    async fn decide(
        &self,
        stimulus: FocusedStimulus,
        cancel: &CancellationToken,
    ) -> Result<Option<ConsciousWave>, PcsError> {
        self.verifier.verify(&stimulus.arena_cap)?;
        if !stimulus.label.can_flow_to(stimulus.arena_cap.clearance()) {
            return Err(SecurityError::ConfidentialityFlowBlocked.into());
        }
        if cancel.is_cancelled() || stimulus.verdict.gear == Gear::Gear0 {
            return Ok(None);
        }
        let label = stimulus
            .trigger_tail
            .iter()
            .fold(stimulus.label.clone(), |label, turn| {
                label.combine(&turn.label)
            });
        if !label.can_flow_to(stimulus.arena_cap.clearance()) {
            return Err(SecurityError::ConfidentialityFlowBlocked.into());
        }
        let arena = stimulus.arena_cap.key();
        let execution = self.world.execution.load();
        let res = self.world.mind.load().modulators.resolution_level;
        let res = if res.is_finite() {
            res.clamp(0.05, 0.98)
        } else {
            0.05
        };
        let introspect = stimulus.introspection_hops < 3 && res >= 0.25;
        let permits = |action: &ActionDescriptor| {
            label.integrity >= action.min_integrity
                && (introspect || action.action_id.as_ref() != INTROSPECTION_ACTION)
        };
        let config = self.world.config.load();
        let can_reflect = config.persona.dynamics_prior.motivation.is_some();
        let mind = self.world.mind.load();
        // Appraising a renewed concern can neither reserve an effector nor
        // take the fast path, even if the judge suggests a concrete action.
        let mut catalog: Cow<'_, [ActionDescriptor]> = if stimulus.concern.is_some() {
            Cow::Borrowed(&[])
        } else {
            execution.choices(
                arena,
                &label,
                can_reflect.then_some(mind.agency.practice.as_ref()),
                self.clock.unix_now(),
            )
        };
        if catalog.iter().any(|a| !permits(a)) {
            let mut filtered = catalog.into_owned();
            filtered.retain(permits);
            catalog = Cow::Owned(filtered);
        }
        // The absence of effectors is not the absence of a decision. The
        // introspection depth guard must still terminate self-review.
        if catalog.is_empty() && (!can_reflect || stimulus.introspection_hops >= 3) {
            return Ok(None);
        }
        let wave_id = Uuid::now_v7();
        let initial = execution.clone();
        let verdict = &stimulus.verdict;
        let policy = &config.config.system_one;
        let high = (policy.confidence_high - 0.15 * (1.0 - res))
            .clamp(policy.confidence_low.clamp(0.0, 0.99), 0.99);
        let direct = verdict
            .preferred_action_id
            .as_ref()
            .and_then(|id| catalog.iter().find(|a| &a.action_id == id));
        let mut bindings = BTreeMap::new();
        let (gear, plan) = if let Some(action) = direct.filter(|action| {
            // A direct signature supplies no arguments. Required inputs need a plan.
            !action.requires_arguments()
                && verdict.gear == Gear::Gear1
                && verdict.gear_confidence.is_finite()
                && verdict.action_confidence.is_finite()
                && verdict.gear_confidence >= high
                && verdict.action_confidence >= high
        }) {
            (
                Gear::Gear1,
                Plan {
                    identity: None,
                    thought: None,
                    actions: vec![PlannedAction {
                        action_id: action.action_id.clone(),
                        args: Value::Null,
                        cancel_tasks: Vec::new(),
                    }],
                },
            )
        } else {
            let gear = if verdict.gear == Gear::Gear3 {
                Gear::Gear3
            } else {
                Gear::Gear2
            };
            if let Some(methods) = initial.methods.get(arena) {
                bindings = name_methods(&mut catalog, methods);
            }
            let proposals = pcs_core::bus::RequestOrigin::new(
                arena,
                stimulus.trigger_seq,
                &label,
                Some(wave_id),
                None,
            )
            .scope(self.plan(&stimulus, &label, gear, &catalog, &initial, cancel))
            .await?;
            (gear, proposals)
        };
        self.verifier.verify(&stimulus.arena_cap)?;
        if cancel.is_cancelled() {
            return Ok(None);
        }
        let execution = self.world.execution.load();
        let mut tracks = BTreeSet::new();
        let mut actions_without_track = BTreeSet::new();
        let mut actions = Vec::new();
        let silent = plan.actions.is_empty();
        let has_thought = plan.thought.is_some();
        let deliberation = plan
            .thought
            .filter(|_| can_reflect)
            .and_then(|v| serde_json::from_value::<Reflection>(v).ok())
            .and_then(Reflection::checked)
            .map(|reflection| Deliberation {
                reflection,
                observation: stimulus.observation,
            });
        for proposal in plan.actions.into_iter().take(MAX_ACTIONS) {
            if !catalog.iter().any(|a| a.action_id == proposal.action_id) {
                continue;
            }
            // Check membership *before* resolution. Guessing a correct but
            // unoffered generation cannot bypass this decision's interface.
            let concrete = bindings
                .get(&proposal.action_id)
                .unwrap_or(&proposal.action_id);
            let Some(action) = execution
                .action_space
                .get(arena)
                .into_iter()
                .flat_map(|items| items.iter())
                .filter(|a| permits(a))
                .find(|action| &action.action_id == concrete)
            else {
                continue;
            };
            let unique = match &action.track_id {
                Some(track) => tracks.insert(track.clone()),
                None => actions_without_track.insert(action.action_id.clone()),
            };
            if !unique {
                continue;
            }
            let ongoing = |snapshot: &pcs_core::schema::ExecutionState| {
                snapshot
                    .running_tasks
                    .values()
                    .find(|t| {
                        t.arena_key == *arena
                            && t.action_id == action.action_id
                            && t.activity.is_some()
                    })
                    .cloned()
            };
            // The pre-plan snapshot is the CAS base. A late plan cannot restart a finished activity.
            if let Some(old) = ongoing(&initial) {
                let Some(live) = ongoing(&execution) else {
                    continue;
                };
                if old.task_id != live.task_id
                    || old.label != label
                    || old.activity.as_ref().map(|s| s.revision)
                        != live.activity.as_ref().map(|s| s.revision)
                {
                    continue;
                }
                if let Some(state) = old.activity.filter(|s| !s.pending) {
                    let instruction = proposal
                        .args
                        .get("instruction")
                        .and_then(|s| s.as_str())
                        .unwrap_or_default();
                    let yield_at_boundary = proposal
                        .args
                        .get("yield_at_boundary")
                        .and_then(|s| s.as_bool())
                        .unwrap_or(false);
                    if yield_at_boundary
                        || (!instruction.trim().is_empty() && instruction != state.instruction)
                    {
                        self.control
                            .publish(ControlEvent::Revise(pcs_core::schema::Revision {
                                task: old.task_id,
                                cap: stimulus.arena_cap.clone(),
                                label: label.clone(),
                                expected: state.revision,
                                trigger_seq: stimulus.trigger_seq,
                                instruction: instruction.chars().take(512).collect(),
                                yield_at_boundary,
                            }))?;
                    }
                }
                continue;
            }
            if ongoing(&execution).is_some() {
                continue;
            }
            if let Some(active) = execution.running_tasks.values().find(|t| {
                t.arena_key == *arena
                    && t.activity.is_some()
                    && t.track_id.is_some()
                    && t.track_id == action.track_id
            }) {
                // A lower-integrity proposal cannot revise the protected task. It
                // can contribute an expression hint only to its own linked turn.
                if let Some(text) = proposal.args.get("instruction").and_then(Value::as_str) {
                    self.projections
                        .expression(active, stimulus.trigger_seq, &label, text);
                }
                continue;
            }
            let cancel_tasks = proposal
                .cancel_tasks
                .into_iter()
                .filter(|id| {
                    let literal = id.to_string();
                    stimulus.trigger_tail.iter().any(|turn| {
                        turn.role == pcs_core::schema::TurnRole::User
                            && turn.content.contains(&literal)
                    }) && execution.running_tasks.get(id).is_some_and(|task| {
                        &task.arena_key == arena
                            && label.integrity >= task.label.integrity
                            && label.can_flow_to(&task.label.confidentiality)
                    })
                })
                .collect();
            let mut args = proposal.args;
            if action.action_id.as_ref() == INTROSPECTION_ACTION {
                if !args.is_object() {
                    args = match args.as_str() {
                        Some(instruction) => json!({"instruction":instruction}),
                        None => json!({}),
                    };
                }
                // The signer owns this field, regardless of the planner proposal.
                args["introspection_hops"] =
                    json!(stimulus.introspection_hops.saturating_add(1).min(3));
            }
            actions.push(ActionEnvelope {
                task_id: Uuid::now_v7(),
                action_id: action.action_id.clone(),
                track_id: action.track_id.clone(),
                args,
                cancel_tasks,
            });
        }
        // Invalid or stale action lists are not evidence of a deliberate pause.
        if actions.is_empty()
            && !(can_reflect && silent && (!has_thought || deliberation.is_some()))
        {
            return Ok(None);
        }
        Ok(Some(ConsciousWave {
            identity: plan.identity.map(Arc::new),
            deliberation,
            wave_id,
            arena_cap: stimulus.arena_cap,
            effective_label: label,
            gear,
            needs_deep_recall: stimulus.verdict.needs_deep_recall,
            trigger_seq: stimulus.trigger_seq,
            trigger_tail: stimulus.trigger_tail,
            actions,
            mono_ts: self.clock.mono_now(),
        }))
    }

    async fn plan(
        &self,
        stimulus: &FocusedStimulus,
        label: &pcs_core::security::SecurityLabel,
        gear: Gear,
        catalog: &[ActionDescriptor],
        initial: &pcs_core::schema::ExecutionState,
        cancel: &CancellationToken,
    ) -> Result<Plan, PcsError> {
        let can_reflect = self
            .world
            .config
            .load()
            .persona
            .dynamics_prior
            .motivation
            .is_some();
        let (instruction, schema) = if stimulus.concern.is_some() {
            if !can_reflect || !catalog.is_empty() || stimulus.observation.is_some() {
                return Err(PcsError::Cancelled("appraisal context changed".into()));
            }
            Appraisal::question()
        } else {
            action_question(stimulus, label, catalog, initial, can_reflect)
        };
        let request = cancel.child_token();
        let scope = CortexScope {
            task: ModelTaskRole::ExecutivePlanner,
            arena_cap: &stimulus.arena_cap,
            security_label: label,
            gear,
            trigger_seq: stimulus.trigger_seq,
            trigger_tail: &stimulus.trigger_tail,
            offered_actions: catalog,
            needs_deep_recall: stimulus.verdict.needs_deep_recall,
            cancel_token: request.clone(),
        };
        let value = tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(Plan{identity: None, actions: Vec::new(), thought: None}),
            result = tokio::time::timeout(PLANNING_TIMEOUT, self.cortices.plan(scope,
                &instruction,
                &schema, stimulus.qos)) => {
                request.cancel();
                result.map_err(|_| PcsError::Cancelled("executive planning timed out".into()))??
            }
        };
        if let Some((id, revision)) = stimulus.concern {
            let mind = self.world.mind.load();
            let now = self.clock.unix_now();
            let subject = mind
                .agency
                .concerns
                .iter()
                .find(|c| {
                    c.id == id
                        && c.revision == revision
                        && c.reviewed < revision
                        && c.visible(stimulus.arena_cap.key(), label, now)
                })
                .ok_or_else(|| PcsError::Cancelled("appraisal superseded".into()))?;
            return Appraisal::resolve(value.value, subject);
        }
        let mut plan: Plan =
            serde_json::from_value(value.value).map_err(|error| PcsError::Inference {
                message: format!("invalid executive action plan: {error}"),
                retriable: false,
            })?;
        plan.identity = value.identity;
        Ok(plan)
    }

    pub async fn run(
        &self,
        mut input: mpsc::Receiver<FocusedStimulus>,
        shutdown: CancellationToken,
    ) -> Result<(), PcsError> {
        let mut queued = VecDeque::<FocusedStimulus>::new();
        let mut closed = false;
        loop {
            let principal = queued
                .iter()
                .position(|s| effective_integrity(s) == IntegrityLevel::PrincipalVerified);
            let next = principal
                .and_then(|i| queued.remove(i))
                .or_else(|| queued.pop_front());
            let stimulus = match next {
                Some(focus) => focus,
                None if closed => break,
                None => {
                    tokio::select! {
                        biased;
                        () = shutdown.cancelled() => break,
                        item = input.recv() => match item {
                            Some(focus) => focus,
                            None => break,
                        }
                    }
                }
            };
            let low = effective_integrity(&stimulus) == IntegrityLevel::UntrustedExternal;
            let request = shutdown.child_token();
            let _guard = request.clone().drop_guard();
            let dispatch = self.dispatch(stimulus, &request);
            tokio::pin!(dispatch);
            let mut preempt_at = None;
            loop {
                tokio::select! {
                    biased;
                    () = shutdown.cancelled() => return Ok(()),
                    result = &mut dispatch => {
                        if let Err(error) = result {
                            if matches!(error, PcsError::Bus(_)) {
                                return Err(error);
                            }
                            tracing::warn!(%error, "executive assessment failed");
                        }
                        break;
                    }
                    () = tokio::time::sleep_until(preempt_at.unwrap_or_else(tokio::time::Instant::now)),
                        if preempt_at.is_some() => {
                        request.cancel();
                        break;
                    }
                    item = input.recv(), if low && !closed && preempt_at.is_none() => match item {
                        Some(next) => {
                            if effective_integrity(&next) == IntegrityLevel::PrincipalVerified {
                                let wait = self.world.config.load().config.qos.preempt_wait_ms;
                                preempt_at = Some(tokio::time::Instant::now() + Duration::from_millis(wait));
                            }
                            queued.push_back(next);
                        }
                        None => closed = true,
                    },
                }
            }
        }
        Ok(())
    }
}

fn effective_integrity(stimulus: &FocusedStimulus) -> IntegrityLevel {
    stimulus
        .trigger_tail
        .iter()
        .fold(stimulus.label.integrity, |level, t| {
            level.min(t.label.integrity)
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cortices::tests::world;
    use pcs_core::{
        bus::TelemetryBroadcast,
        clock::{TokioWallClock, UnixMs},
        future::BoxFuture,
        ports::SegmentStream,
        schema::{ExecutionState, JudgeInput, JudgeVerdict, QoSClass, TurnEntry, TurnRole},
        security::{create_arena_registry, ConfidentialityScope, IntegrityLevel, SecurityLabel},
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct Planner(
        AtomicUsize,
        Option<tokio::sync::mpsc::UnboundedSender<CancellationToken>>,
        Option<Value>,
    );

    impl CorticesPort for Planner {
        fn judge<'a>(
            &'a self,
            _: CortexScope<'a>,
            _: &'a JudgeInput<'a>,
            _: QoSClass,
        ) -> BoxFuture<'a, Result<JudgeVerdict, PcsError>> {
            Box::pin(async { Err(PcsError::Config("unexpected judge call".into())) })
        }
        fn speak<'a>(
            &'a self,
            _: CortexScope<'a>,
            _: &'a str,
            _: QoSClass,
        ) -> BoxFuture<'a, Result<SegmentStream, PcsError>> {
            Box::pin(async { Err(PcsError::Config("unexpected speak call".into())) })
        }
        fn plan<'a>(
            &'a self,
            scope: CortexScope<'a>,
            _: &'a str,
            schema: &'a Value,
            _: QoSClass,
        ) -> BoxFuture<'a, Result<pcs_core::ports::PlanOutput, PcsError>> {
            Box::pin(async move {
                self.0.fetch_add(1, Ordering::Relaxed);
                let actions = &schema["properties"]["actions"];
                if schema["properties"]["adopt"].is_object() {
                    assert!(scope.offered_actions.is_empty() && actions.is_null());
                    assert_eq!(scope.gear, Gear::Gear2);
                } else if scope.offered_actions.is_empty() {
                    assert_eq!(actions["maxItems"], 0);
                    assert!(schema["properties"]["thought"].is_object());
                } else {
                    let offered: Vec<_> =
                        scope.offered_actions.iter().map(|a| &a.action_id).collect();
                    assert_eq!(
                        actions["items"]["properties"]["action_id"]["enum"],
                        json!(offered)
                    );
                }
                if let Some(value) = &self.2 {
                    tokio::task::yield_now().await;
                    return Ok(value.clone().into());
                }
                if let Some(started) = &self.1 {
                    let _ = started.send(scope.cancel_token.clone());
                    return std::future::pending().await;
                }
                assert!(matches!(scope.gear, Gear::Gear2 | Gear::Gear3));
                assert_eq!(
                    scope.security_label.integrity,
                    IntegrityLevel::UntrustedExternal
                );
                Ok(
                    json!({"actions":[{"action_id":"restricted"},{"action_id":"say","args":{"instruction":"reply"}}]}).into(),
                )
            })
        }
    }

    fn scene(
        cap: &pcs_core::security::ArenaCap,
        gear: Gear,
        gear_confidence: f64,
        action_confidence: f64,
        id: &str,
    ) -> FocusedStimulus {
        let clearance = cap.clearance();
        FocusedStimulus {
            concern: None,
            observation: None,
            arena_cap: cap.clone(),
            label: SecurityLabel {
                confidentiality: ConfidentialityScope::Public,
                integrity: IntegrityLevel::PrincipalVerified,
            },
            trigger_seq: 7,
            trigger_tail: Arc::from([TurnEntry {
                observation_kind: Default::default(),
                observation: None,
                attachments: Vec::new(),
                sender_anchor: None,
                interrupted: false,
                internal: false,
                arena_seq: 7,
                role: TurnRole::User,
                content: "new".into(),
                label: SecurityLabel {
                    confidentiality: clearance.clone(),
                    integrity: IntegrityLevel::UntrustedExternal,
                },
                unix_ts: UnixMs(0),
            }]),
            verdict: JudgeVerdict {
                reception: None,
                affect_impulse: 0,
                gear,
                salience: 0.9,
                gear_confidence,
                action_confidence,
                needs_deep_recall: true,
                preferred_action_id: Some(id.into()),
            },
            qos: QoSClass::Realtime,
            introspection_hops: 0,
            admission: None,
        }
    }

    #[tokio::test]
    async fn empty_catalog_can_reflect_but_bad_plans_are_not_silence(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mut world, _writer) = world()?;
        let mut config = (*world.config.load()).clone();
        config.persona.dynamics_prior.motivation = Some(Default::default());
        world.config = pcs_core::state::create_state_slot(config).0;
        let (registrar, verifier) = create_arena_registry();
        let cap =
            registrar.mint_or_rotate("studio".into(), ConfidentialityScope::PrincipalPrivate)?;
        let observation = Uuid::now_v7();
        let plan = json!({"topic":"  Unanswered  question  ", "need":"certainty","note":"Still uncertain","lean":"open"});
        for (value, accepted, written) in [
            (json!({"actions":[]}), true, false),
            (json!({"actions":[], "thought":plan}), true, true),
            (
                json!({"actions":[], "thought":{"goal":"invented"}}),
                false,
                false,
            ),
            (
                json!({"actions":[{"action_id":"missing"}],"thought":plan}),
                false,
                false,
            ),
        ] {
            let bus = ReliableControlBus::new(TelemetryBroadcast::new());
            let events = bus.subscribe("silent")?;
            let engine = ExecutiveEngine::new(
                world.clone(),
                verifier.clone(),
                Arc::new(Planner(AtomicUsize::new(0), None, Some(value))),
                bus,
                Arc::new(TokioWallClock::new()),
            );
            let mut focus = scene(&cap, Gear::Gear2, 0.9, 0.1, "");
            focus.observation = Some(observation);
            let wave = engine.dispatch(focus, &CancellationToken::new()).await?;
            assert_eq!(wave.is_some(), accepted);
            assert_eq!(
                matches!(events.try_recv().as_deref(),Some(ControlEvent::ConsciousBroadcast(w)) if w.actions.is_empty()),
                accepted
            );
            let decision = wave.and_then(|w| w.deliberation);
            assert_eq!(decision.is_some(), written);
            if let Some(d) = decision {
                assert_eq!(d.observation, Some(observation));
                assert_eq!(d.reflection.topic, "unanswered question");
            }
            assert!(events.try_recv().is_none());
        }
        Ok(())
    }
    #[tokio::test]
    async fn renewed_concern_cannot_invoke_a_method_or_invent_its_subject(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::agency::{Concern, Need};
        let (mut world, mut actions) = world()?;
        let mut config = (*world.config.load()).clone();
        config.persona.dynamics_prior.motivation = Some(Default::default());
        world.config = pcs_core::state::create_state_slot(config).0;
        let (registrar, verifier) = create_arena_registry();
        let cap =
            registrar.mint_or_rotate("room".into(), ConfidentialityScope::PrincipalPrivate)?;
        let mut state = ExecutionState::default();
        state.action_space.insert(
            cap.key().clone(),
            Arc::from([ActionDescriptor {
                action_id: "say".into(),
                description: "say".into(),
                parameters_schema: json!({}),
                min_integrity: IntegrityLevel::UntrustedExternal,
                track_id: None,
            }]),
        );
        actions.publish(state);
        let clock = Arc::new(TokioWallClock::new());
        let mut mind = (*world.mind.load()).clone();
        let id = Uuid::now_v7();
        let label = SecurityLabel {
            confidentiality: cap.clearance().clone(),
            integrity: IntegrityLevel::PrincipalVerified,
        };
        Arc::make_mut(&mut mind.agency)
            .concerns
            .push_back(Arc::new(Concern {
                id,
                arena: cap.key().clone(),
                label: label.clone(),
                topic: "water".into(),
                note: "not yet known".into(),
                need: Need::Certainty,
                wave: Uuid::now_v7(),
                contact: None,
                updated: clock.unix_now(),
                revision: 3,
                reviewed: 2,
                samples: VecDeque::new(),
                results: VecDeque::new(),
            }));
        world.mind = pcs_core::state::create_state_slot(mind).0;
        let adopt = json!({"adopt":true,"reason":"reports differ","purpose":"compare levels","stop_when":"both readings are known"});
        for (reply, revision, expected) in [
            (adopt.clone(), 3, Some(true)),
            (
                json!({"adopt":false,"reason":"settled already"}),
                3,
                Some(false),
            ),
            (adopt, 2, None),
            (
                json!({"adopt":false,"reason":"no","purpose":"yes"}),
                3,
                None,
            ),
            (json!({"adopt":true,"reason":"missing details"}), 3, None),
            (json!({"adopt":false,"reason":"   "}), 3, None),
            (
                json!({"adopt":false,"reason":"no","actions":[{"action_id":"say"}]}),
                3,
                None,
            ),
        ] {
            let bus = ReliableControlBus::new(TelemetryBroadcast::new());
            let events = bus.subscribe("appraise")?;
            let engine = ExecutiveEngine::new(
                world.clone(),
                verifier.clone(),
                Arc::new(Planner(AtomicUsize::new(0), None, Some(reply))),
                bus,
                clock.clone(),
            );
            let mut focus = scene(&cap, Gear::Gear1, 1., 1., "say");
            focus.concern = Some((id, revision));
            focus.label = label.clone();
            let tail = &mut Arc::make_mut(&mut focus.trigger_tail)[0];
            tail.label = label.clone();
            tail.role = TurnRole::Summary;
            tail.internal = true;
            let result = engine.dispatch(focus, &CancellationToken::new()).await;
            if let Some(pursuing) = expected {
                let wave = result?.ok_or("appraisal was not broadcast")?;
                assert!(wave.actions.is_empty());
                let d = wave.deliberation.ok_or("no appraisal")?;
                assert!(d.observation.is_none());
                assert_eq!(d.reflection.topic, "water");
                assert_eq!(d.reflection.need, Need::Certainty);
                assert_eq!(d.reflection.pursue.is_some(), pursuing);
                assert!(events.try_recv().is_some());
            } else {
                assert!(!matches!(result, Ok(Some(_))));
            }
            assert!(events.try_recv().is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn planning_names_are_local_and_a_reload_cannot_retarget_them(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mut world, mut writer) = world()?;
        let mut config = (*world.config.load()).clone();
        config.persona.dynamics_prior.motivation = Some(Default::default());
        world.config = pcs_core::state::create_state_slot(config).0;
        let (registrar, verifier) = create_arena_registry();
        let cap =
            registrar.mint_or_rotate("room".into(), ConfidentialityScope::PrincipalPrivate)?;
        let generation = |id: &str| {
            let item = |name: &str| ActionDescriptor {
                action_id: name.into(),
                description: name.into(),
                parameters_schema: json!({}),
                min_integrity: IntegrityLevel::UntrustedExternal,
                track_id: None,
            };
            let mut state = ExecutionState::default();
            state.action_space.insert(
                cap.key().clone(),
                Arc::from([item(id), item("@1"), item(INTROSPECTION_ACTION)]),
            );
            Arc::make_mut(&mut state.methods).insert(
                cap.key().clone(),
                BTreeMap::from([
                    (
                        id.into(),
                        Method {
                            identity: "meter".into(),
                            equivalent: None,
                        },
                    ),
                    (
                        "@1".into(),
                        Method {
                            identity: "@1".into(),
                            equivalent: None,
                        },
                    ),
                ]),
            );
            state
        };
        for (requested, proposal, reload, expected) in [
            (Gear::Gear2, "@2", false, Some("meter/v1")),
            (Gear::Gear2, "@1", false, Some("@1")),
            (Gear::Gear2, "meter/v1", false, None),
            (Gear::Gear2, INTROSPECTION_ACTION, false, None),
            (Gear::Gear2, "@2", true, None),
            (Gear::Gear1, "meter/v1", false, Some("meter/v1")),
            (Gear::Gear1, "@2", false, Some("meter/v1")),
        ] {
            writer.publish(generation("meter/v1"));
            let bus = ReliableControlBus::new(TelemetryBroadcast::new());
            let events = bus.subscribe("names")?;
            let planner = Arc::new(Planner(
                AtomicUsize::new(0),
                None,
                Some(json!({"actions":[{"action_id":proposal,"args":{"value":37}}]})),
            ));
            let engine = ExecutiveEngine::new(
                world.clone(),
                verifier.clone(),
                planner.clone(),
                bus,
                Arc::new(TokioWallClock::new()),
            );
            let mut focus = scene(&cap, requested, 1., 1., proposal);
            focus.introspection_hops = 3;
            let stop = CancellationToken::new();
            // The planner yields once after seeing its schema.
            let (answer, ()) = tokio::join!(biased; engine.dispatch(focus, &stop), async {
                if reload {
                    assert_eq!(planner.0.load(Ordering::Relaxed), 1);
                    writer.publish(generation("meter/v2"));
                }
            });
            let wave = answer?;
            assert_eq!(events.try_recv().is_some(), expected.is_some());
            let direct = requested == Gear::Gear1 && proposal == "meter/v1";
            assert_eq!(planner.0.load(Ordering::Relaxed), usize::from(!direct));
            if let Some(id) = expected {
                let wave = wave.ok_or("missing dispatch")?;
                assert_eq!(wave.actions.len(), 1);
                assert_eq!(wave.actions[0].action_id.as_ref(), id);
                if !direct {
                    assert_eq!(wave.actions[0].args["value"], 37);
                }
            } else {
                assert!(wave.is_none());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn executive_requires_two_confidences_a_live_action_and_propagates_taint(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (world, mut writer) = world()?;
        let (registrar, verifier) = create_arena_registry();
        let arena = pcs_core::security::ArenaKey::from("arena");
        let clearance = ConfidentialityScope::ArenaScoped(arena.clone());
        let cap = registrar.mint_or_rotate(arena.clone(), clearance.clone())?;
        let action = |id: &str, min_integrity| ActionDescriptor {
            action_id: id.into(),
            description: id.into(),
            parameters_schema: json!({}),
            min_integrity,
            track_id: None,
        };
        let mut execution = ExecutionState::default();
        execution.action_space.insert(
            arena,
            Arc::from([
                action("say", IntegrityLevel::UntrustedExternal),
                action("restricted", IntegrityLevel::TrustedPeer),
            ]),
        );
        writer.publish(execution);
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let events = bus.subscribe("executive-test")?;
        let planner = Arc::new(Planner::default());
        let engine = ExecutiveEngine::new(
            world,
            verifier,
            planner.clone(),
            bus,
            Arc::new(TokioWallClock::new()),
        );
        let shutdown = CancellationToken::new();
        let focused = |gear, gc, ac, id: &str| scene(&cap, gear, gc, ac, id);
        for (requested, gc, ac, id, expected) in [
            (Gear::Gear1, 0.8, 0.8, "say", Gear::Gear1),
            (Gear::Gear1, 0.60, 0.9, "say", Gear::Gear2),
            (Gear::Gear1, 0.9, 0.60, "say", Gear::Gear2),
            (Gear::Gear1, 0.9, 0.9, "restricted", Gear::Gear2),
            (Gear::Gear1, 0.9, 0.9, "missing", Gear::Gear2),
            (Gear::Gear3, 0.9, 0.9, "say", Gear::Gear3),
        ] {
            let wave = engine
                .dispatch(focused(requested, gc, ac, id), &shutdown)
                .await?
                .ok_or("missing wave")?;
            assert_eq!(wave.gear, expected);
            assert_eq!(wave.arena_cap, cap);
            assert_eq!(wave.effective_label.confidentiality, clearance);
            assert_eq!(
                wave.effective_label.integrity,
                IntegrityLevel::UntrustedExternal
            );
            assert_eq!(wave.trigger_seq, 7);
            assert!(wave.needs_deep_recall);
            assert_eq!(wave.actions.len(), 1);
            assert_eq!(wave.actions[0].action_id.as_ref(), "say");
            assert!(
                matches!(events.try_recv().as_deref(), Some(ControlEvent::ConsciousBroadcast(event)) if event.wave_id == wave.wave_id)
            );
        }
        assert_eq!(planner.0.load(Ordering::Relaxed), 5);
        assert!(events.try_recv().is_none());
        Ok(())
    }
    #[tokio::test(start_paused = true)]
    async fn principal_preempts_slow_plan_and_three_hop_reviews_converge(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (world, mut writer) = world()?;
        let (registrar, verifier) = create_arena_registry();
        let cap = registrar.mint_or_rotate("room".into(), ConfidentialityScope::Public)?;
        let mut execution = ExecutionState::default();
        execution.action_space.insert(
            cap.key().clone(),
            ["say", INTROSPECTION_ACTION]
                .into_iter()
                .map(|id| ActionDescriptor {
                    action_id: id.into(),
                    description: id.into(),
                    parameters_schema: Value::Null,
                    min_integrity: IntegrityLevel::UntrustedExternal,
                    track_id: None,
                })
                .collect(),
        );
        writer.publish(execution);
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let events = bus.subscribe("test-preempt")?;
        let (started, mut waiting) = mpsc::unbounded_channel();
        let engine = Arc::new(ExecutiveEngine::new(
            world,
            verifier,
            Arc::new(Planner(AtomicUsize::new(0), Some(started), None)),
            bus,
            Arc::new(TokioWallClock::new()),
        ));
        let focus = |seq, level, hops, gear, id: &str| FocusedStimulus {
            concern: None,
            observation: None,
            arena_cap: cap.clone(),
            label: SecurityLabel {
                integrity: level,
                confidentiality: ConfidentialityScope::Public,
            },
            trigger_seq: seq,
            trigger_tail: Arc::from([]),
            verdict: JudgeVerdict {
                reception: None,
                salience: 1.,
                gear,
                gear_confidence: 1.,
                action_confidence: 1.,
                preferred_action_id: Some(id.into()),
                needs_deep_recall: false,
                affect_impulse: 0,
            },
            introspection_hops: hops,
            admission: None,
            qos: QoSClass::Realtime,
        };
        let stop = CancellationToken::new();
        let (send, recv) = mpsc::channel(8);
        let runner = engine.clone();
        let token = stop.clone();
        let run = tokio::spawn(async move { runner.run(recv, token).await });
        send.send(focus(
            1,
            IntegrityLevel::UntrustedExternal,
            0,
            Gear::Gear2,
            "say",
        ))
        .await?;
        let low = waiting.recv().await.ok_or("low planning not started")?;
        send.send(focus(
            2,
            IntegrityLevel::PrincipalVerified,
            0,
            Gear::Gear1,
            "say",
        ))
        .await?;
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(79)).await;
        assert!(!low.is_cancelled());
        assert!(events.try_recv().is_none());
        tokio::time::advance(Duration::from_millis(1)).await;
        let event = events.recv().await.ok_or("no priority wave")?;
        assert!(matches!(event.as_ref(),ControlEvent::ConsciousBroadcast(w) if w.trigger_seq==2));
        assert!(low.is_cancelled());
        for hops in [1, 2] {
            let authorized = engine
                .decide(
                    focus(
                        3,
                        IntegrityLevel::TrustedPeer,
                        hops,
                        Gear::Gear1,
                        INTROSPECTION_ACTION,
                    ),
                    &stop,
                )
                .await?
                .ok_or("early introspection cutoff")?;
            assert_eq!(authorized.actions[0].args["introspection_hops"], hops + 1);
            assert_eq!(
                authorized.actions[0].action_id.as_ref(),
                INTROSPECTION_ACTION
            );
        }
        let only_review = ActionDescriptor {
            action_id: INTROSPECTION_ACTION.into(),
            description: String::new(),
            parameters_schema: Value::Null,
            min_integrity: IntegrityLevel::UntrustedExternal,
            track_id: None,
        };
        let mut state = ExecutionState::default();
        state
            .action_space
            .insert(cap.key().clone(), Arc::from([only_review]));
        writer.publish(state);
        assert!(engine
            .decide(
                focus(
                    4,
                    IntegrityLevel::TrustedPeer,
                    3,
                    Gear::Gear1,
                    INTROSPECTION_ACTION
                ),
                &stop
            )
            .await?
            .is_none());
        stop.cancel();
        run.await??;
        Ok(())
    }
}
