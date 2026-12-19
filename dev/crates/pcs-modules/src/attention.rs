//! Fair arena scheduling, burst coalescing and first-pass salience routing.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    ops::Bound::{Excluded, Unbounded},
    sync::Arc,
    time::Duration,
};

use pcs_core::{
    bus::{AttentionFrame, PerceptRouter, TelemetryEvent},
    error::PcsError,
    ports::{CortexScope, CorticesPort},
    schema::{
        Gear, JudgeInput, JudgeVerdict, ModelTaskRole, PerceptOriginClass, QoSClass,
        StampedPercept, TurnEntry, TurnRole,
    },
    security::{ArenaCap, ArenaKey, IntegrityLevel, SecurityLabel},
    state::WorldState,
};
use tokio::{sync::mpsc, time::Instant};
use tokio_util::sync::CancellationToken;

const TRIGGER_TAIL_LIMIT: usize = 32;
const HABIT_WINDOW: Duration = Duration::from_secs(2);
const MAX_TRACKED_SOURCES: usize = 4_096;
const JUDGE_TIMEOUT: Duration = Duration::from_secs(3);

/// Correlates an internal percept with the signed action that produced it.
#[derive(Clone, Default)]
pub struct ReviewLineage(Arc<std::sync::Mutex<VecDeque<ReviewOrigin>>>);
struct ReviewOrigin {
    cap: ArenaCap,
    id: uuid::Uuid,
    hops: u8,
}
impl ReviewLineage {
    pub(crate) fn record(&self, cap: &ArenaCap, id: uuid::Uuid, hops: u8) {
        let mut pending = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Folded router frames may never be assessed. Discarding an old identity
        // closes its review budget; it never opens another chain.
        if pending.len() == 1024 {
            pending.pop_front();
        }
        pending.push_back(ReviewOrigin {
            cap: cap.clone(),
            id,
            hops,
        });
    }
    pub(crate) fn take(&self, cap: &ArenaCap, id: uuid::Uuid) -> Option<u8> {
        let mut pending = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let index = pending.iter().position(|e| e.cap == *cap && e.id == id)?;
        pending.remove(index).map(|e| e.hops)
    }
}

pub struct FocusedStimulus {
    pub(crate) concern: Option<(uuid::Uuid, u64)>,
    /// A batch has at most one source of fresh evidence. Internal summaries never qualify.
    pub observation: Option<uuid::Uuid>,
    pub arena_cap: ArenaCap,
    pub label: SecurityLabel,
    pub trigger_seq: u64,
    pub trigger_tail: Arc<[TurnEntry]>,
    pub verdict: JudgeVerdict,
    pub qos: QoSClass,
    pub introspection_hops: u8,
    // Bounded admission for ordinary work leaves room for principal traffic to
    // reach the executive even when a slow planner is consuming its input.
    pub(crate) admission: Option<tokio::sync::OwnedSemaphorePermit>,
}

// Keep principal traffic independently ready even while an external burst is open.
type Lane = (ArenaKey, IntegrityLevel);
type OtherStateSink = Arc<dyn Fn(&StampedPercept, &SecurityLabel, u8) + Send + Sync>;
type Source = (ArenaKey, IntegrityLevel, Option<String>);

struct Pending {
    concern: Option<(uuid::Uuid, u64)>,
    cap: ArenaCap,
    label: SecurityLabel,
    deadline: Instant,
    percepts: VecDeque<Arc<StampedPercept>>,
    introspection_hops: u8,
}

impl Pending {
    fn new(frame: &AttentionFrame, deadline: Instant) -> Self {
        Self {
            concern: frame.concern,
            cap: frame.arena_cap.clone(),
            label: frame.latest.label.clone(),
            deadline,
            percepts: VecDeque::new(),
            introspection_hops: 0,
        }
    }

    fn push(&mut self, frame: AttentionFrame, hops: u8) {
        if !self.percepts.is_empty() || frame.digest.is_some() {
            self.concern = None;
        }
        self.label = self.label.combine(
            frame
                .digest
                .as_ref()
                .map_or(&frame.latest.label, |digest| &digest.label),
        );
        self.introspection_hops = hops;
        if self.percepts.len() == TRIGGER_TAIL_LIMIT {
            self.percepts.pop_front();
        }
        self.percepts.push_back(frame.latest);
    }
}

pub struct AttentionGate {
    world: WorldState,
    router: PerceptRouter,
    cortices: Arc<dyn CorticesPort>,
    pending: BTreeMap<Lane, Pending>,
    last_lane: Option<Lane>,
    busy: BTreeSet<Lane>,
    hops: BTreeMap<ArenaKey, (ArenaCap, u8)>,
    reviews: Option<ReviewLineage>,
    mind: Option<crate::mind::MindIngress>,
    other_state: Option<OtherStateSink>,
    sources: HashMap<Source, (Instant, u32)>,
}

impl AttentionGate {
    pub fn new(world: WorldState, router: PerceptRouter, cortices: Arc<dyn CorticesPort>) -> Self {
        Self {
            world,
            router,
            cortices,
            pending: BTreeMap::new(),
            last_lane: None,
            busy: BTreeSet::new(),
            hops: BTreeMap::new(),
            reviews: None,
            mind: None,
            other_state: None,
            sources: HashMap::new(),
        }
    }

    pub fn with_review_lineage(mut self, lineage: ReviewLineage) -> Self {
        self.reviews = Some(lineage);
        self
    }

    pub fn with_mind_ingress(mut self, ingress: crate::mind::MindIngress) -> Self {
        self.mind = Some(ingress);
        self
    }

    pub fn with_other_state_sink(
        mut self,
        sink: impl Fn(&StampedPercept, &SecurityLabel, u8) + Send + Sync + 'static,
    ) -> Self {
        self.other_state = Some(Arc::new(sink));
        self
    }

    fn collect(&mut self, now: Instant) {
        let window = merge_window(self.world.mind.load().modulators.arousal);
        for arena in self.router.arena_keys() {
            for frame in self.router.drain_attention(&arena) {
                // A new epoch discards every buffered frame from the old one.
                for integrity in [
                    IntegrityLevel::UntrustedExternal,
                    IntegrityLevel::TrustedPeer,
                    IntegrityLevel::PrincipalVerified,
                ] {
                    let lane = (arena.clone(), integrity);
                    if self
                        .pending
                        .get(&lane)
                        .is_some_and(|pending| pending.cap != frame.arena_cap)
                    {
                        self.pending.remove(&lane);
                    }
                }
                let integrity = frame.latest.label.integrity;
                let lineage = self
                    .hops
                    .entry(arena.clone())
                    .or_insert_with(|| (frame.arena_cap.clone(), 0));
                if lineage.0 != frame.arena_cap {
                    *lineage = (frame.arena_cap.clone(), 0);
                }
                lineage.1 =
                    if frame.latest.origin_class == PerceptOriginClass::InternalIntrospection {
                        self.reviews.as_ref().map_or_else(
                            || lineage.1.saturating_add(1).min(3),
                            |reviews| {
                                reviews
                                    .take(&frame.arena_cap, frame.latest.percept_id)
                                    .unwrap_or(3)
                            },
                        )
                    } else {
                        0
                    };
                self.pending
                    .entry((arena.clone(), integrity))
                    .or_insert_with(|| Pending::new(&frame, now + window))
                    .push(frame, lineage.1);
            }
        }
    }

    fn take_ready(&mut self, now: Instant) -> Option<Pending> {
        let ready = |(lane, pending): &(&Lane, &Pending)| {
            pending.deadline <= now && !self.busy.contains(*lane)
        };
        let next = self
            .last_lane
            .as_ref()
            .and_then(|last| self.pending.range((Excluded(last), Unbounded)).find(ready))
            .or_else(|| self.pending.iter().find(ready))
            .map(|(lane, _)| lane.clone())?;
        let pending = self.pending.remove(&next);
        self.last_lane = Some(next);
        pending
    }

    fn salience_factor(&mut self, percepts: &VecDeque<Arc<StampedPercept>>, now: Instant) -> f64 {
        self.sources
            .retain(|_, (last, _)| now.duration_since(*last) <= HABIT_WINDOW);
        let mut repeat_counts = HashMap::new();
        for percept in percepts {
            if percept.origin_class != PerceptOriginClass::External
                || percept.label.integrity == IntegrityLevel::PrincipalVerified
            {
                return 1.0;
            }
            *repeat_counts
                .entry((
                    percept.arena_key.clone(),
                    percept.label.integrity,
                    percept.sender_anchor.clone(),
                ))
                .or_insert(0_u32) += 1;
        }
        let mut factor = 0.0_f64;
        for (source, repeats) in repeat_counts {
            if self.sources.len() == MAX_TRACKED_SOURCES && !self.sources.contains_key(&source) {
                factor = 1.0;
                continue;
            }
            let entry = self.sources.entry(source).or_insert((now, 0));
            entry.0 = now;
            entry.1 = entry.1.saturating_add(repeats);
            factor = factor.max(1.0 / (1.0 + 0.25 * f64::from(entry.1.saturating_sub(1))));
        }
        factor
    }

    fn assess(
        &mut self,
        pending: Pending,
        shutdown: &CancellationToken,
    ) -> impl std::future::Future<Output = Result<Option<FocusedStimulus>, PcsError>> + Send + 'static
    {
        let factor = self.salience_factor(&pending.percepts, Instant::now());
        let assessment = Assessment {
            world: self.world.clone(),
            router: self.router.clone(),
            cortices: self.cortices.clone(),
            mind: self.mind.clone(),
            other_state: self.other_state.clone(),
        };
        assessment.evaluate(pending, factor, shutdown.clone())
    }

    pub async fn run(mut self, output: mpsc::Sender<FocusedStimulus>, shutdown: CancellationToken) {
        let mut jobs = tokio::task::JoinSet::new();
        let ordinary = Arc::new(tokio::sync::Semaphore::new(output.max_capacity()));
        let mut lanes = HashMap::new();
        loop {
            if shutdown.is_cancelled() || output.is_closed() {
                break;
            }
            let now = Instant::now();
            self.collect(now);
            while let Some(batch) = self.take_ready(now) {
                let lane = (batch.cap.key().clone(), batch.label.integrity);
                self.busy.insert(lane.clone());
                let work = self.assess(batch, &shutdown);
                let output = output.clone();
                let stop = shutdown.clone();
                let admission = ordinary.clone();
                let job = jobs.spawn(async move {
                    match work.await {
                        Ok(Some(mut stimulus)) => {
                            if stimulus.label.integrity != IntegrityLevel::PrincipalVerified {
                                let permit = tokio::select! {
                                    () = stop.cancelled() => return,
                                    permit = admission.acquire_owned() => permit,
                                };
                                let Ok(permit) = permit else { return };
                                stimulus.admission = Some(permit);
                            }
                            tokio::select! {
                                () = stop.cancelled() => {},
                                _ = output.send(stimulus) => {},
                            }
                        }
                        Ok(None) => {}
                        Err(error) => tracing::warn!(%error, "attention assessment failed"),
                    }
                });
                lanes.insert(job.id(), lane);
            }
            let deadline = self
                .pending
                .iter()
                .filter(|(lane, _)| !self.busy.contains(*lane))
                .map(|(_, p)| p.deadline)
                .min();
            tokio::select! {
                () = shutdown.cancelled() => break,
                () = output.closed() => break,
                completed = jobs.join_next_with_id(), if !jobs.is_empty() => {
                    if let Some(result) = completed {
                        let id = match result {
                            Ok((id, ())) => id,
                            Err(error) => {
                                tracing::warn!(%error, "assessment worker stopped");
                                error.id()
                            }
                        };
                        if let Some(lane) = lanes.remove(&id) {
                            self.busy.remove(&lane);
                        }
                    }
                }
                () = self.router.attention_ready() => {}
                () = tokio::time::sleep_until(deadline.unwrap_or(now)), if deadline.is_some() => {}
            }
        }
        jobs.shutdown().await;
    }
}

struct Assessment {
    world: WorldState,
    router: PerceptRouter,
    cortices: Arc<dyn CorticesPort>,
    mind: Option<crate::mind::MindIngress>,
    other_state: Option<OtherStateSink>,
}
impl Assessment {
    async fn evaluate(
        self,
        pending: Pending,
        factor: f64,
        shutdown: CancellationToken,
    ) -> Result<Option<FocusedStimulus>, PcsError> {
        let mut percepts = pending
            .percepts
            .into_iter()
            .map(|frame| (*frame).clone())
            .collect::<Vec<_>>();
        let Some(last) = percepts.last() else {
            return Ok(None);
        };
        let trigger_seq = last.arena_seq;
        let observation = percepts
            .iter()
            .all(|p| p.origin_class == PerceptOriginClass::External)
            .then_some(last.percept_id);
        let assessed_at = last.mono_ts;
        let trigger_tail: Arc<[TurnEntry]> = percepts
            .iter()
            .map(|frame| TurnEntry {
                observation_kind: frame.observation_kind,
                observation: (frame.origin_class == PerceptOriginClass::External)
                    .then_some(frame.percept_id),
                attachments: frame.attachments.clone(),
                sender_anchor: frame.sender_anchor.clone(),
                interrupted: false,
                internal: frame.origin_class != PerceptOriginClass::External,
                arena_seq: frame.arena_seq,
                role: if frame.origin_class == PerceptOriginClass::External {
                    TurnRole::User
                } else {
                    TurnRole::Summary
                },
                content: frame.content.clone(),
                label: frame.label.clone(),
                unix_ts: frame.unix_ts,
            })
            .collect();
        let config = self.world.config.load();
        let contexts = self.world.contexts.load();
        let execution = self.world.execution.load();
        let arena = pending.cap.key();
        let snapshot = self.world.mind.load();
        let choices = execution.choices(
            arena,
            &pending.label,
            config
                .persona
                .dynamics_prior
                .motivation
                .as_ref()
                .map(|_| snapshot.agency.practice.as_ref()),
            last.unix_ts,
        );
        let actions = choices.as_ref();
        let principal = pending.label.integrity == IntegrityLevel::PrincipalVerified;
        let qos = if percepts
            .iter()
            .any(|p| p.origin_class == PerceptOriginClass::External)
        {
            QoSClass::Realtime
        } else {
            QoSClass::Background
        };
        let first = percepts[0].arena_seq;
        let frozen = contexts
            .get(arena)
            .into_iter()
            .flat_map(|context| context.frozen_turns.iter())
            .take_while(|turn| turn.arena_seq < first)
            .filter(|turn| !turn.internal)
            .cloned()
            .collect::<Vec<_>>();
        // Goals are dynamic judge evidence. Keep the frozen history and the
        // original trigger bytes that the executive will sign intact.
        if let Some(frame) = percepts.iter_mut().rev().find(|p| {
            matches!(
                p.origin_class,
                PerceptOriginClass::InternalDmn | PerceptOriginClass::InternalIntrospection
            )
        }) {
            for goal in self
                .world
                .mind
                .load()
                .temporal_goals
                .iter()
                .filter(|goal| {
                    goal.visible_in(arena, &pending.label)
                        && (goal.progress.purpose.is_none()
                            || config.persona.dynamics_prior.motivation.is_some())
                        && goal.progress.status == pcs_core::schema::GoalStatus::Active
                })
                .take(4)
            {
                frame.content.push_str("\n待跟进：");
                frame.content.extend(goal.description.chars().take(160));
                frame.label = frame.label.combine(&goal.origin_label);
            }
        }
        if let Some(frame) = percepts.last_mut() {
            for (id, s) in execution.activities(arena, &pending.label) {
                frame.content.push_str(&format!(
                    "\n[进行中 {:?}，意图 {:?}，状态 {:?}。已有控制足以处理时无需追加动作，目标冲突或遇阻时考虑重新规划。]",
                    id.as_ref(),s.instruction,s.phase
                ));
            }
        }
        // The question refers only to the adjacent, already visible assistant turn.
        // Never attach a receipt to a merged, augmented or newly revised input.
        let prior = &config.persona.dynamics_prior;
        let history = self.world.mind.load().interactions.clone();
        let candidate = prior
            .motivation
            .as_ref()
            .filter(|cfg| cfg.assess_reception)
            .filter(|_| execution.activities(arena, &pending.label).next().is_none())
            .and_then(|_| history.candidate(&percepts, &frozen, prior.dmn_idle_threshold_ms));
        let input = JudgeInput {
            assess_reception: candidate.is_some(),
            persona: &config.persona,
            frozen_turns: &frozen,
            percepts: &percepts,
            actions,
        };
        let origin =
            pcs_core::bus::RequestOrigin::new(arena, trigger_seq, &pending.label, None, None);
        let mut retried = false;
        let mut verdict = loop {
            let request = shutdown.child_token();
            let _guard = request.clone().drop_guard();
            let scope = CortexScope {
                task: ModelTaskRole::AttentionJudge,
                arena_cap: &pending.cap,
                security_label: &pending.label,
                gear: Gear::Gear0,
                trigger_seq,
                trigger_tail: &trigger_tail,
                offered_actions: &[],
                needs_deep_recall: false,
                cancel_token: request.clone(),
            };
            let result = tokio::select! {
                biased;
                ()=shutdown.cancelled()=>return Ok(None),
                r=tokio::time::timeout(JUDGE_TIMEOUT,origin.scope(self.cortices.judge(scope,&input,qos)))=>r.unwrap_or_else(|_|Err(PcsError::Inference{message:"attention judge timed out".into(),retriable:true})),
            };
            request.cancel();
            match result {
                Ok(v) => {
                    if let (Some(sink), Some(external)) = (
                        &self.other_state,
                        percepts
                            .iter()
                            .rev()
                            .find(|p| p.origin_class == PerceptOriginClass::External),
                    ) {
                        sink(external, &pending.label, v.affect_impulse);
                    }
                    break v;
                }
                Err(PcsError::Inference {
                    retriable: true, ..
                }) if !retried => {
                    retried = true;
                    tokio::select! {()=shutdown.cancelled()=>return Ok(None),()=tokio::time::sleep(Duration::from_millis(250))=>{}}
                }
                Err(PcsError::Inference { .. }) if principal => {
                    break JudgeVerdict {
                        reception: None,
                        affect_impulse: 0,
                        salience: 1.0,
                        gear: Gear::Gear2,
                        gear_confidence: 0.0,
                        needs_deep_recall: false,
                        preferred_action_id: None,
                        action_confidence: 0.0,
                    }
                }
                Err(e) => return Err(e),
            }
        };
        // Publish before Gear0 returns. This is an observation, never a new percept.
        if let (Some(a), Some(reception), [event]) =
            (candidate, verdict.reception, percepts.as_slice())
        {
            use pcs_core::feedback::{Assessment as Reading, EvidenceSource, Feedback};
            if let Some(sender) = &a.sender {
                self.router.feedback(
                    &pending.cap,
                    Feedback {
                        task_id: a.task_id,
                        revision: a.revision,
                        arena: arena.clone(),
                        label: event.label.clone(),
                        sender: sender.clone(),
                        assessment: Reading {
                            id: event.percept_id,
                            at: event.unix_ts,
                            source: EvidenceSource::Interpretation,
                            reception: Some(reception),
                            defer_until: None,
                        },
                    },
                )?;
            }
        }
        if let Some(mind) = &self.mind {
            if let Some(event) = percepts.last() {
                mind.observe_event(
                    arena,
                    &pending.label,
                    verdict.affect_impulse,
                    assessed_at,
                    event.percept_id,
                );
            }
        }
        let mind = self.world.mind.load();
        let threshold = finite_unit(mind.modulators.selection_threshold, 0.5);
        if verdict.gear == Gear::Gear0
            && verdict.gear_confidence < config.config.system_one.confidence_low
            && finite_unit(verdict.salience, 0.0) >= threshold
        {
            verdict.gear = Gear::Gear2;
        }
        let adjustment = match (&verdict.preferred_action_id, percepts.as_slice()) {
            (Some(action), [frame])
                if !principal
                    && prior.motivation.is_some()
                    && frame.origin_class == PerceptOriginClass::External
                    && frame.label == pending.label
                    && frame.label.integrity == IntegrityLevel::TrustedPeer
                    && actions.iter().any(|a| {
                        &a.action_id == action && a.min_integrity <= frame.label.integrity
                    }) =>
            {
                frame.sender_anchor.as_deref().map_or(0., |sender| {
                    mind.interactions
                        .predict(arena, &frame.label, sender, action, frame.unix_ts)
                        .adjustment()
                })
            }
            _ => 0.,
        };
        let passed = verdict.gear != Gear::Gear0
            && (principal
                || (finite_unit(verdict.salience, 0.0) + adjustment).clamp(0., 1.) * factor
                    >= threshold);
        self.router
            .telemetry()
            .publish(TelemetryEvent::AttentionAssessed {
                arena_key: arena.clone(),
                trigger_seq,
                salience: finite_unit(verdict.salience, 0.0),
                gear: verdict.gear,
                gear_confidence: finite_unit(verdict.gear_confidence, 0.0),
                action_confidence: finite_unit(verdict.action_confidence, 0.0),
                needs_deep_recall: verdict.needs_deep_recall,
                passed,
                confidentiality: pending.label.confidentiality.join(pending.cap.clearance()),
            });
        if !passed {
            return Ok(None);
        }
        Ok(Some(FocusedStimulus {
            concern: pending.concern,
            observation,
            arena_cap: pending.cap,
            label: pending.label,
            trigger_seq,
            trigger_tail,
            verdict,
            qos,
            introspection_hops: pending.introspection_hops,
            admission: None,
        }))
    }
}

fn finite_unit(value: f64, fallback: f64) -> f64 {
    if value.is_finite() {
        value.clamp(0.0, 1.0)
    } else {
        fallback
    }
}

fn merge_window(arousal: f64) -> Duration {
    let arousal = finite_unit(arousal, 0.5);
    let ms = if arousal <= 0.3 {
        800.0 - arousal * (400.0 / 0.3)
    } else if arousal < 0.7 {
        400.0 - (arousal - 0.3) * (300.0 / 0.4)
    } else {
        100.0 - (arousal - 0.7) * (50.0 / 0.3)
    };
    Duration::from_millis(ms.round() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cortices::tests::world;
    use pcs_core::{
        clock::{MonoMs, UnixMs},
        future::BoxFuture,
        ports::SegmentStream,
        schema::Percept,
        security::{create_arena_registry, ConfidentialityScope},
    };
    use serde_json::Value;
    use uuid::Uuid;

    #[derive(Default)]
    struct Judge {
        near: Option<f64>,
        scripted: bool,
        calls: std::sync::Mutex<Vec<(IntegrityLevel, u64, Instant)>>,
    }

    impl CorticesPort for Judge {
        fn judge<'a>(
            &'a self,
            scope: CortexScope<'a>,
            input: &'a JudgeInput<'a>,
            _: QoSClass,
        ) -> BoxFuture<'a, Result<JudgeVerdict, PcsError>> {
            Box::pin(async move {
                if self.scripted {
                    let level = scope.security_label.integrity;
                    let seq = scope.trigger_seq;
                    self.calls
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .push((level, seq, Instant::now()));
                    if level == IntegrityLevel::PrincipalVerified {
                        return Err(PcsError::Inference {
                            message: "transient".into(),
                            retriable: true,
                        });
                    }
                    if level == IntegrityLevel::UntrustedExternal && seq == 1 {
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    }
                    if level == IntegrityLevel::TrustedPeer {
                        assert!(input
                            .percepts
                            .iter()
                            .any(|t| t.content.contains("visible-goal")));
                        assert!(!input
                            .percepts
                            .iter()
                            .any(|t| t.content.contains("private-goal")));
                        return Ok(JudgeVerdict {
                            reception: None,
                            salience: 1.0,
                            gear: Gear::Gear0,
                            gear_confidence: 0.1,
                            affect_impulse: 0,
                            needs_deep_recall: false,
                            preferred_action_id: None,
                            action_confidence: 0.0,
                        });
                    }
                }
                Ok(JudgeVerdict {
                    reception: None,
                    affect_impulse: 0,
                    salience: self.near.unwrap_or(
                        if scope.security_label.integrity == IntegrityLevel::PrincipalVerified {
                            0.01
                        } else {
                            1.0
                        },
                    ),
                    gear: Gear::Gear1,
                    gear_confidence: 1.0,
                    needs_deep_recall: false,
                    preferred_action_id: self.near.map(|_| "speak".into()),
                    action_confidence: 0.0,
                })
            })
        }
        fn speak<'a>(
            &'a self,
            _: CortexScope<'a>,
            _: &'a str,
            _: QoSClass,
        ) -> BoxFuture<'a, Result<SegmentStream, PcsError>> {
            Box::pin(async { Err(PcsError::Config("unexpected speak".into())) })
        }
        fn plan<'a>(
            &'a self,
            _: CortexScope<'a>,
            _: &'a str,
            _: &'a Value,
            _: QoSClass,
        ) -> BoxFuture<'a, Result<pcs_core::ports::PlanOutput, PcsError>> {
            Box::pin(async { Err(PcsError::Config("unexpected plan".into())) })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn matched_contact_history_only_changes_marginal_choices(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::{
            feedback::{Assessment as Reading, Attempt, EvidenceSource, Feedback},
            schema::{ActionDescriptor, Reception},
            state::create_state_slot,
        };
        let (mut state, mut writer) = world()?;
        let mut config = (*state.config.load()).clone();
        config.persona.dynamics_prior.motivation = Some(Default::default());
        state.config = create_state_slot(config).0;
        let mut mind = (*state.mind.load()).clone();
        let label = SecurityLabel {
            integrity: IntegrityLevel::TrustedPeer,
            confidentiality: ConfidentialityScope::Public,
        };
        let (registrar, verifier) = create_arena_registry();
        let cap = registrar.mint_or_rotate("room".into(), ConfidentialityScope::Public)?;
        let action = ActionDescriptor {
            action_id: "speak".into(),
            description: "talk".into(),
            min_integrity: IntegrityLevel::UntrustedExternal,
            parameters_schema: Value::Null,
            track_id: None,
        };
        let mut execution = (*state.execution.load()).clone();
        execution
            .action_space
            .insert(cap.key().clone(), Arc::from([action.clone()]));
        writer.publish(execution);
        let history = Arc::make_mut(&mut mind.interactions);
        for (sender, value) in [("a", Reception::Welcome), ("b", Reception::Decline)] {
            for i in 1..=2 {
                let task_id = Uuid::now_v7();
                let at = UnixMs(i);
                let prediction = history.predict(cap.key(), &label, sender, &action.action_id, at);
                history.record(Attempt {
                    task_id,
                    action: action.action_id.clone(),
                    arena: cap.key().clone(),
                    label: label.clone(),
                    sender: Some(sender.into()),
                    trigger_seq: i as u64,
                    issued_at: at,
                    observed_at: at,
                    delivered_segments: 1,
                    complete: true,
                    prediction,
                    revision: 0,
                    assessment: None,
                });
                assert!(history.apply(&Feedback {
                    task_id,
                    revision: 0,
                    arena: cap.key().clone(),
                    label: label.clone(),
                    sender: sender.into(),
                    assessment: Reading {
                        id: Uuid::now_v7(),
                        at,
                        source: EvidenceSource::Report,
                        reception: Some(value),
                        defer_until: None
                    }
                }));
            }
        }
        let threshold = mind.modulators.selection_threshold;
        state.mind = create_state_slot(mind).0;
        for (offset, expected) in [
            (-0.1, [false, false, false]),
            (-0.01, [true, false, false]),
            (0.01, [true, false, true]),
            (0.1, [true, true, true]),
        ] {
            for (sender, pass) in ["a", "b", "new"].into_iter().zip(expected) {
                let router =
                    PerceptRouter::new(verifier.clone(), std::num::NonZeroUsize::MIN, |_| {});
                router.restore_watermarks([(cap.key().clone(), 2)]);
                let mut gate = AttentionGate::new(
                    state.clone(),
                    router.clone(),
                    Arc::new(Judge {
                        near: Some(threshold + offset),
                        ..Default::default()
                    }),
                );
                router.route(
                    &cap,
                    Percept {
                        attachments: vec![],
                        percept_id: Uuid::now_v7(),
                        sender_anchor: Some(sender.into()),
                        origin_class: PerceptOriginClass::External,
                        label: label.clone(),
                        content: "identical".into(),
                        mono_ts: MonoMs(3),
                        unix_ts: UnixMs(3),
                    },
                )?;
                let now = Instant::now();
                gate.collect(now);
                let pending = gate
                    .take_ready(now + Duration::from_secs(1))
                    .ok_or("missing frame")?;
                assert_eq!(
                    gate.assess(pending, &CancellationToken::new())
                        .await?
                        .is_some(),
                    pass,
                    "{sender} {offset}"
                );
            }
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn batches_are_fair_and_principal_bypasses_habituation(
    ) -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(merge_window(0.0), Duration::from_millis(800));
        assert_eq!(merge_window(0.3), Duration::from_millis(400));
        assert_eq!(merge_window(0.7), Duration::from_millis(100));
        assert_eq!(merge_window(1.0), Duration::from_millis(50));
        let (world, _) = world()?;
        let (registrar, verifier) = create_arena_registry();
        let a = registrar.mint_or_rotate("a".into(), ConfidentialityScope::Public)?;
        let b = registrar.mint_or_rotate("b".into(), ConfidentialityScope::Public)?;
        let capacity = std::num::NonZeroUsize::new(8).ok_or("invalid capacity")?;
        let router = PerceptRouter::new(verifier, capacity, |_| {});
        let source = |integrity| Percept {
            attachments: Vec::new(),
            percept_id: Uuid::now_v7(),
            sender_anchor: Some("same source".into()),
            origin_class: PerceptOriginClass::External,
            label: SecurityLabel {
                confidentiality: ConfidentialityScope::Public,
                integrity,
            },
            content: "message".into(),
            mono_ts: MonoMs(0),
            unix_ts: UnixMs(0),
        };
        let mut gate = AttentionGate::new(world, router.clone(), Arc::new(Judge::default()));
        for _ in 0..8 {
            router.route(&a, source(IntegrityLevel::UntrustedExternal))?;
        }
        router.route(&a, source(IntegrityLevel::PrincipalVerified))?;
        router.route(&b, source(IntegrityLevel::UntrustedExternal))?;
        let now = Instant::now();
        gate.collect(now);
        assert!(gate.take_ready(now).is_none());
        let deadline = now + Duration::from_millis(800);
        let stop = CancellationToken::new();
        let first = gate.take_ready(deadline).ok_or("missing noisy batch")?;
        assert!(gate.assess(first, &stop).await?.is_none());
        let principal = gate.take_ready(deadline).ok_or("missing principal lane")?;
        let focused = gate
            .assess(principal, &stop)
            .await?
            .ok_or("principal suppressed")?;
        assert_eq!(focused.label.integrity, IntegrityLevel::PrincipalVerified);
        assert_eq!(focused.trigger_seq, 9);
        let next = gate.take_ready(deadline).ok_or("missing second arena")?;
        assert_eq!(next.cap, b);

        // Identical text cannot give an ordinary frame authority to bind
        // a follow-up, in either merge order (including no router overflow).
        let id = Uuid::now_v7();
        for sequence in [&[true][..], &[true, false], &[false, true]] {
            for &review in sequence {
                let mut percept = source(IntegrityLevel::PrincipalVerified);
                if review {
                    percept.origin_class = PerceptOriginClass::InternalDmn;
                    percept.sender_anchor = None;
                    router.route_idle(&a, percept, pcs_core::agency::Cue::Concern(id, 4))?;
                } else {
                    router.route(&a, percept)?;
                }
                gate.collect(now);
            }
            let pending = gate.take_ready(deadline).ok_or("missing batch")?;
            assert_eq!(pending.percepts.len(), sequence.len());
            assert_eq!(pending.concern, (sequence.len() == 1).then_some((id, 4)));
        }
        Ok(())
    }
    #[tokio::test(start_paused = true)]
    async fn three_lanes_judge_concurrently_retry_principal_and_preserve_fifo(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mut state, _writer) = world()?;
        let mut mind = (*state.mind.load()).clone();
        let public = SecurityLabel {
            integrity: IntegrityLevel::TrustedPeer,
            confidentiality: ConfidentialityScope::Public,
        };
        mind.temporal_goals = [
            ("visible-goal", public.clone()),
            (
                "private-goal",
                SecurityLabel {
                    confidentiality: ConfidentialityScope::PrincipalPrivate,
                    ..public.clone()
                },
            ),
        ]
        .into_iter()
        .map(|(d, l)| pcs_core::schema::TemporalGoal {
            progress: Default::default(),
            description: d.into(),
            origin_label: l,
            due_unix_ms: None,
            target_entity_id: None,
        })
        .collect();
        let (mind, _writer) = pcs_core::state::create_state_slot(mind);
        state.mind = mind;
        let (registrar, verifier) = create_arena_registry();
        let cap = registrar.mint_or_rotate("room".into(), ConfidentialityScope::Public)?;
        let router = PerceptRouter::new(verifier, std::num::NonZeroUsize::MIN, |_| {});
        let send = |level, origin| {
            router.route(
                &cap,
                Percept {
                    attachments: Vec::new(),
                    percept_id: Uuid::now_v7(),
                    sender_anchor: None,
                    origin_class: origin,
                    label: SecurityLabel {
                        integrity: level,
                        ..public.clone()
                    },
                    content: "hello".into(),
                    mono_ts: MonoMs(0),
                    unix_ts: UnixMs(0),
                },
            )
        };
        let judge = Arc::new(Judge {
            scripted: true,
            ..Default::default()
        });
        let gate = AttentionGate::new(state, router.clone(), judge.clone());
        let (tx, mut rx) = mpsc::channel(8);
        let stop = CancellationToken::new();
        let worker = tokio::spawn(gate.run(tx, stop.clone()));
        send(
            IntegrityLevel::UntrustedExternal,
            PerceptOriginClass::External,
        )?;
        send(IntegrityLevel::TrustedPeer, PerceptOriginClass::InternalDmn)?;
        send(
            IntegrityLevel::PrincipalVerified,
            PerceptOriginClass::External,
        )?;
        let peer = rx.recv().await.ok_or("missing peer")?;
        assert_eq!((peer.trigger_seq, peer.verdict.gear), (2, Gear::Gear2));
        send(
            IntegrityLevel::UntrustedExternal,
            PerceptOriginClass::External,
        )?;
        let principal = rx.recv().await.ok_or("lost principal after retry")?;
        assert_eq!(
            (principal.trigger_seq, principal.verdict.gear),
            (3, Gear::Gear2)
        );
        assert_eq!(rx.recv().await.ok_or("missing initial low")?.trigger_seq, 1);
        assert_eq!(rx.recv().await.ok_or("missing second low")?.trigger_seq, 4);
        let calls = judge
            .calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let attempts: Vec<_> = calls
            .iter()
            .filter(|(lvl, _, _)| *lvl == IntegrityLevel::PrincipalVerified)
            .collect();
        assert_eq!(attempts.len(), 2);
        assert!(attempts[1].2 - attempts[0].2 >= Duration::from_millis(250));
        stop.cancel();
        worker.await?;
        Ok(())
    }
    #[tokio::test(start_paused = true)]
    async fn late_review_keeps_signed_hop_budget_after_external_reset(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (world, _) = world()?;
        let (registrar, verifier) = create_arena_registry();
        let cap = registrar.mint_or_rotate("room".into(), ConfidentialityScope::Public)?;
        let router = PerceptRouter::new(verifier, std::num::NonZeroUsize::MIN, |_| {});
        let lineage = ReviewLineage::default();
        let mut gate = AttentionGate::new(world, router.clone(), Arc::new(Judge::default()))
            .with_review_lineage(lineage.clone());
        let last = Uuid::now_v7();
        lineage.record(&cap, last, 3);
        let deliver =
            |id, origin, gate: &mut AttentionGate| -> Result<u8, Box<dyn std::error::Error>> {
                router.route(
                    &cap,
                    Percept {
                        attachments: Vec::new(),
                        percept_id: id,
                        sender_anchor: None,
                        origin_class: origin,
                        content: "review".into(),
                        label: SecurityLabel {
                            integrity: IntegrityLevel::TrustedPeer,
                            confidentiality: ConfidentialityScope::Public,
                        },
                        mono_ts: MonoMs(0),
                        unix_ts: UnixMs(0),
                    },
                )?;
                let now = Instant::now();
                gate.collect(now);
                Ok(gate
                    .take_ready(now + Duration::from_secs(1))
                    .ok_or("missing stimulus")?
                    .introspection_hops)
            };
        assert_eq!(
            deliver(Uuid::now_v7(), PerceptOriginClass::External, &mut gate)?,
            0
        );
        assert_eq!(
            deliver(last, PerceptOriginClass::InternalIntrospection, &mut gate)?,
            3
        );
        let fresh = Uuid::now_v7();
        lineage.record(&cap, fresh, 1);
        assert_eq!(
            deliver(fresh, PerceptOriginClass::InternalIntrospection, &mut gate)?,
            1
        );
        Ok(())
    }
}
