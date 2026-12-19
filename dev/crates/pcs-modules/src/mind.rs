//! Bounded homeostatic state, metabolic accounting and scoped idle signals.

use crate::memory::sqlite_actor::MindCheckpoint;
use pcs_core::future::BoxFuture;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};
use tokio::sync::Notify;

use nalgebra::SVector;
use pcs_core::{
    agency::{Competition, Cue, Decision, Disposition, Encounter},
    bus::{ControlEvent, MetabolicUsage, PerceptRouter, SubscriberMailbox, TelemetryEvent},
    clock::{MonoMs, TimeSource, UnixMs},
    error::PcsError,
    feedback::{Attempt, Feedback},
    schema::{
        CognitiveModulators, DynamicsPrior, EmotionTrace, EventValue, GoalChange, GoalEvidence,
        GoalStatus, MindState, MotivationConfig, Percept, PerceptOriginClass, RootDrives,
        RuntimeSnapshot, StampedPercept, TemporalGoal, VerifiedOutcome,
    },
    security::{ArenaCap, ArenaKey, ConfidentialityScope, SecurityLabel},
    state::{StateReader, StateWriter},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const DEFAULT_MIN: f64 = 0.02;
const DEFAULT_MAX: f64 = 0.98;
const DEFAULT_GAMMA: f64 = 0.35;
const DEFAULT_ALPHA: f64 = 0.05;
const DEFAULT_EXTERNAL_FLOOR: f64 = 0.30;
const BASELINE_TIME_CONSTANT_SECONDS: f64 = 30.0;
const MINUTE_MS: u64 = 60_000;
const TICK_MS: u64 = 1_000;
/// Consecutive idle stimuli back off up to this interval, unless the base is longer.
const DMN_BACKOFF_CAP_MS: u64 = 3_600_000;

/// Effective idle threshold after `n` consecutive idle stimuli in one arena.
fn idle_threshold(base: u64, n: u32) -> u64 {
    base.saturating_mul(2_u64.saturating_pow(n))
        .min(base.max(DMN_BACKOFF_CAP_MS))
}

fn finite_or_zero(input: f64) -> f64 {
    if input.is_finite() {
        input
    } else {
        0.0
    }
}

fn limits(prior: &DynamicsPrior) -> (f64, f64) {
    let min = finite_or_zero(prior.eps_min);
    let max = finite_or_zero(prior.eps_max);
    if 0.0 < min && min < max && max < 1.0 {
        (min, max)
    } else {
        (DEFAULT_MIN, DEFAULT_MAX)
    }
}

/// Analytic OU evolution followed by the closed-form discrete barrier.
/// Seconds are continuous, including the zero-step impulse case.
pub fn step_dcbf_exact(
    current: [f64; 4],
    impulses: [f64; 4],
    dt_seconds: f64,
    prior: &DynamicsPrior,
) -> [f64; 4] {
    project_drives(current, impulses, dt_seconds, prior, 0.0)
}

fn project_drives(
    current: [f64; 4],
    impulses: [f64; 4],
    dt_seconds: f64,
    prior: &DynamicsPrior,
    energy_correction: f64,
) -> [f64; 4] {
    let dt = finite_or_zero(dt_seconds).max(0.0);
    let (low, high) = limits(prior);
    let center = (low + high) * 0.5;
    let radius = (high - low) * 0.5;
    let gamma_0 = finite_or_zero(prior.gamma_0);
    let gamma_0 = if 0.0 < gamma_0 && gamma_0 < 1.0 {
        gamma_0
    } else {
        DEFAULT_GAMMA
    };
    let alpha = finite_or_zero(prior.alpha_cbf);
    let alpha = if alpha > 0.0 { alpha } else { DEFAULT_ALPHA };
    let gamma = (1.0 - (1.0 - gamma_0) * (-alpha * dt).exp()).clamp(0.0, 1.0);
    let base: [f64; 4] = prior.setpoints.into();
    let rates: [f64; 4] = prior.recovery_rates.into();
    std::array::from_fn(|i| {
        let (offset, rate) = prior.motivation.as_ref().map_or((0., rates[i]), |p| {
            (
                p.drift_offsets[i],
                std::f64::consts::LN_2 / p.half_life_seconds[i],
            )
        });
        let setpoint = finite_or_zero(base[i] + offset).clamp(low, high);
        let start = finite_or_zero(current[i]);
        let rate = finite_or_zero(rate).max(0.0);
        let correction = if i == 0 { energy_correction } else { 0.0 };
        let ou = (setpoint + (start - setpoint) * (-rate * dt).exp() - correction).clamp(low, high);
        let barrier = ((ou - low) * (high - ou)).max(0.0);
        let b_min = (1.0 - gamma) * barrier;
        let r_max = (radius * radius - b_min).max(0.0).sqrt();
        let lo = (center - r_max).clamp(low, center);
        let hi = (center + r_max).clamp(center, high);
        (ou + finite_or_zero(impulses[i])).clamp(lo, hi)
    })
}

fn fatigue_config(prior: &DynamicsPrior) -> Option<&MotivationConfig> {
    prior
        .motivation
        .as_ref()
        .filter(|p| p.slow_fatigue_weight > 0.0 && p.valid())
}

/// Energy already contains the slow deficit. Replace just its fast decay with
/// slow decay before projecting impulses, including on restart and appraisal.
fn evolve(
    current: RootDrives,
    slow: f64,
    impulses: [f64; 4],
    dt: f64,
    prior: &DynamicsPrior,
) -> ([f64; 4], f64) {
    let Some(cfg) = fatigue_config(prior) else {
        return (step_dcbf_exact(current.into(), impulses, dt, prior), 0.0);
    };
    let (low, high) = limits(prior);
    let rest = finite_or_zero(prior.setpoints.energy + cfg.drift_offsets[0]).clamp(low, high);
    let slow = finite_or_zero(slow).clamp(0.0, (rest - current.energy).max(0.0));
    let decay = |half_life: f64| (-(std::f64::consts::LN_2 / half_life) * dt).exp();
    let remaining = slow * decay(cfg.slow_half_life_seconds);
    let correction = remaining - slow * decay(cfg.half_life_seconds[0]);
    let next = project_drives(current.into(), impulses, dt, prior, correction);
    (next, remaining.min((rest - next[0]).max(0.0)))
}

pub fn derive_modulators(
    roots: RootDrives,
    prior: &DynamicsPrior,
    emotion_intensity: f64,
) -> CognitiveModulators {
    let (low, high) = limits(prior);
    let valid = |value| finite_or_zero(value).clamp(low, high);
    let roots = SVector::<f64, 4>::from(<[f64; 4]>::from(roots).map(valid));
    let target = SVector::<f64, 4>::from(<[f64; 4]>::from(prior.setpoints).map(valid));
    let max_deviation = target
        .iter()
        .map(|point| (point - low).powi(2).max((high - point).powi(2)))
        .sum::<f64>();
    let deviation = if max_deviation > 0.0 {
        ((roots - target).norm_squared() / max_deviation).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let emo = finite_or_zero(emotion_intensity).clamp(0.0, 1.0);
    let (energy, certainty, competence) = (roots[0], roots[1], roots[2]);
    let arousal =
        ((0.25 + 0.55 * deviation + 0.45 * emo) * (0.50 + 0.50 * energy)).clamp(0.05, 0.98);
    CognitiveModulators {
        arousal,
        selection_threshold: (0.45 + 0.35 * (1.0 - energy) - 0.15 * (1.0 - certainty))
            .clamp(0.15, 0.88),
        resolution_level: (0.65 * energy + 0.35 * competence - 0.25 * (arousal - 0.75).max(0.0))
            .clamp(0.05, 0.98),
    }
}

#[derive(Default)]
struct ExternalBudget {
    charges: VecDeque<(MonoMs, f64)>,
    spent: f64,
}

#[derive(Clone, Copy)]
struct WorkBatch {
    at: MonoMs,
    floor: f64,
    external: f64,
}

impl ExternalBudget {
    fn available(&mut self, now: MonoMs, limit: f64) -> f64 {
        while self
            .charges
            .front()
            .is_some_and(|(at, _)| now.elapsed_since(*at) >= MINUTE_MS)
        {
            if let Some((_, charge)) = self.charges.pop_front() {
                self.spent = (self.spent - charge).max(0.0);
            }
        }
        if self.charges.is_empty() {
            self.spent = 0.0;
        }
        (limit - self.spent).max(0.0)
    }

    fn charge(&mut self, now: MonoMs, amount: f64) {
        if amount <= 0.0 {
            return;
        }
        if let Some((_, charge)) = self.charges.back_mut().filter(|(at, _)| *at == now) {
            *charge += amount;
        } else {
            self.charges.push_back((now, amount));
        }
        self.spent += amount;
    }

    /// A trusted fragment at the same instant may displace external work at
    /// the floor. Only that batch's own already-admitted charge can be released.
    fn revise(&mut self, now: MonoMs, previous: f64, amount: f64) {
        if amount >= previous {
            self.charge(now, amount - previous);
        } else if let Some((_, charge)) = self.charges.back_mut().filter(|(at, _)| *at == now) {
            let refund = (previous - amount).min(*charge);
            *charge -= refund;
            self.spent = (self.spent - refund).max(0.0);
        }
    }
}

struct DmnSource {
    cap: ArenaCap,
    label: SecurityLabel,
    active_at: MonoMs,
}

struct PendingDmn {
    cue: Cue,
    cap: ArenaCap,
    label: SecurityLabel,
    seq: u64,
    at: MonoMs,
}

#[derive(Default)]
struct IngressUpdates {
    external: BTreeMap<ArenaKey, DmnSource>,
    affect: BTreeMap<ArenaKey, (SecurityLabel, u8, MonoMs, Uuid)>,
}

/// Synchronous host callbacks coalesce bursts without blocking on async work.
#[derive(Clone, Default)]
pub struct MindIngress {
    updates: Arc<Mutex<IngressUpdates>>,
    ready: Arc<Notify>,
}
impl MindIngress {
    pub fn observe_percept(&self, cap: &ArenaCap, percept: &StampedPercept) {
        if percept.origin_class != PerceptOriginClass::External
            || cap.key() != &percept.arena_key
            || !percept.label.can_flow_to(cap.clearance())
        {
            return;
        }
        let mut pending = self.updates.lock().unwrap_or_else(PoisonError::into_inner);
        if pending
            .external
            .get(cap.key())
            .map_or(true, |prior| prior.active_at <= percept.mono_ts)
        {
            pending.external.insert(
                cap.key().clone(),
                DmnSource {
                    cap: cap.clone(),
                    label: percept.label.clone(),
                    active_at: percept.mono_ts,
                },
            );
        }
        self.ready.notify_one();
    }

    pub fn observe_event(
        &self,
        arena: &ArenaKey,
        label: &SecurityLabel,
        score: u8,
        now: MonoMs,
        id: Uuid,
    ) {
        if !(1..=4).contains(&score) {
            return;
        }
        self.updates
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .affect
            .insert(arena.clone(), (label.clone(), score, now, id));
        self.ready.notify_one();
    }
}
type CheckpointSink =
    Arc<dyn Fn(MindCheckpoint) -> BoxFuture<'static, Result<(), PcsError>> + Send + Sync>;

/// Inputs owned by the supervised mind task.
pub struct MindRuntime {
    pub configuration: StateReader<RuntimeSnapshot>,
    pub control: Arc<SubscriberMailbox>,
    pub clock: Arc<dyn TimeSource>,
    pub router: PerceptRouter,
    pub shutdown: CancellationToken,
}

struct PendingAttempt {
    attempt: Attempt,
    forecast: Option<pcs_core::practice::Forecast>,
    started: bool,
}

pub struct MindModule {
    reader: StateReader<MindState>,
    writer: StateWriter<MindState>,
    prior: DynamicsPrior,
    blended_setpoint: RootDrives,
    budget: ExternalBudget,
    /// One zero-duration barrier for all work fragments at the same instant.
    work_batch: Option<WorkBatch>,
    dmn_sources: BTreeMap<ArenaKey, DmnSource>,
    last_dmn_arena: Option<ArenaKey>,
    pending_dmn: BTreeMap<ArenaKey, PendingDmn>,
    /// Attribution only. An expired reservation may still have a late broadcast.
    /// No authority, retries or checkpoint data are recovered from this queue.
    outstanding_offers: VecDeque<(ArenaCap, SecurityLabel, Decision)>,
    issued: BTreeMap<Uuid, PendingAttempt>,
    /// Idle stimuli sent per arena since its last external percept. Not persisted.
    dmn_backoff: BTreeMap<ArenaKey, u32>,
    last_social: BTreeMap<ArenaKey, MonoMs>,
    last_external: MonoMs,
    wall: UnixMs,
    offset_minutes: i32,
    execution: Option<StateReader<pcs_core::schema::ExecutionState>>,
    ingress: MindIngress,
    checkpoint_sink: Option<CheckpointSink>,
    telemetry: Option<pcs_core::bus::TelemetryBroadcast>,
}

impl MindModule {
    pub fn initial_state(prior: &DynamicsPrior, now: MonoMs) -> MindState {
        let (low, high) = limits(prior);
        let roots = <[f64; 4]>::from(prior.setpoints)
            .map(|point| finite_or_zero(point).clamp(low, high))
            .into();
        MindState {
            slow_fatigue: 0.0,
            agency: Default::default(),
            interactions: Default::default(),
            root_drives: roots,
            modulators: derive_modulators(roots, prior, 0.0),
            emotion_traces: Arc::from([]),
            temporal_goals: Arc::from([]),
            updated_mono_ms: now,
        }
    }

    pub fn new(
        reader: StateReader<MindState>,
        writer: StateWriter<MindState>,
        prior: DynamicsPrior,
    ) -> Self {
        let blended_setpoint = prior.setpoints;
        let last_external = reader.load().updated_mono_ms;
        Self {
            reader,
            writer,
            prior,
            blended_setpoint,
            budget: ExternalBudget::default(),
            work_batch: None,
            dmn_sources: BTreeMap::new(),
            last_dmn_arena: None,
            pending_dmn: BTreeMap::new(),
            outstanding_offers: VecDeque::new(),
            issued: BTreeMap::new(),
            dmn_backoff: BTreeMap::new(),
            last_social: BTreeMap::new(),
            last_external,
            wall: UnixMs(0),
            offset_minutes: 0,
            execution: None,
            ingress: MindIngress::default(),
            checkpoint_sink: None,
            telemetry: None,
        }
    }

    /// Change the target prior without replacing the published roots or traces.
    pub fn with_execution(
        mut self,
        execution: StateReader<pcs_core::schema::ExecutionState>,
    ) -> Self {
        self.execution = Some(execution);
        self
    }
    pub fn reconfigure(&mut self, prior: DynamicsPrior) {
        self.work_batch = None;
        self.prior = prior;
    }

    fn active_prior(&self, dt: f64) -> DynamicsPrior {
        let (low, high) = limits(&self.prior);
        let old: [f64; 4] = self.blended_setpoint.into();
        let target: [f64; 4] = self.prior.setpoints.into();
        let blend = -(-dt / BASELINE_TIME_CONSTANT_SECONDS).exp_m1();
        let blended = std::array::from_fn(|i| {
            let from = finite_or_zero(old[i]).clamp(low, high);
            let to = finite_or_zero(target[i]).clamp(low, high);
            (from + (to - from) * blend).clamp(low, high)
        })
        .into();
        let mut active = self.prior.clone();
        active.setpoints = blended;
        active
    }
    pub fn advance(&mut self, now: MonoMs, impulses: [f64; 4], usage: MetabolicUsage) {
        self.advance_scaled(now, impulses, usage, self.prior.metabolic_token_cost_scale);
    }
    fn advance_scaled(
        &mut self,
        now: MonoMs,
        mut impulses: [f64; 4],
        usage: MetabolicUsage,
        cost: f64,
    ) {
        let previous = self.reader.load();
        let now = now.max(previous.updated_mono_ms);
        let dt = now.elapsed_since(previous.updated_mono_ms) as f64 / 1_000.0;
        let (low, high) = limits(&self.prior);
        let active = self.active_prior(dt);
        self.blended_setpoint = active.setpoints;
        let scale = finite_or_zero(cost).max(0.0);
        let trusted = scale * usage.trusted_cost as f64;
        let requested = scale * usage.external_cost as f64;
        let available = self.budget.available(
            now,
            finite_or_zero(active.external_metabolic_cap_per_min).max(0.0),
        );
        impulses[0] = finite_or_zero(impulses[0]);
        if impulses[0] != 0.0 {
            self.work_batch = None;
        }
        let external_floor = if active.external_energy_floor.is_finite() {
            active.external_energy_floor
        } else {
            DEFAULT_EXTERNAL_FLOOR
        }
        .clamp(low, high);
        let mut next;
        let mut slow_fatigue;
        if let Some(cfg) = fatigue_config(&active) {
            (next, slow_fatigue) = evolve(
                previous.root_drives,
                previous.slow_fatigue,
                impulses,
                dt,
                &active,
            );
            // Area of q * [(1-w) exp(-t/tf) + w tf/ts exp(-t/ts)] is q tf.
            // The rolling cap stays in units of admitted q, before normalization.
            let slow_gain =
                cfg.slow_fatigue_weight * (cfg.half_life_seconds[0] / cfg.slow_half_life_seconds);
            let gain = (1.0 - cfg.slow_fatigue_weight) + slow_gain;
            let charge = requested.min(available);
            if trusted > 0.0 || charge > 0.0 {
                // Settle the work as a single instantaneous impulse. A timer
                // tick just before it cannot change the available barrier.
                let mut batch =
                    self.work_batch
                        .filter(|b| b.at == now)
                        .unwrap_or_else(|| WorkBatch {
                            at: now,
                            floor: step_dcbf_exact(next, [-f64::MAX, 0., 0., 0.], 0., &active)[0],
                            external: 0.0,
                        });
                let before = next[0];
                // Reapply this instant's admitted external work last, even if
                // it arrived before the trusted parts of the same batch.
                let trusted_only = before + batch.external * gain;
                let after_trusted = (trusted_only - trusted * gain)
                    .max(batch.floor)
                    .min(trusted_only);
                let external = batch.external + charge;
                next[0] = (after_trusted - external * gain)
                    .max(batch.floor)
                    .max(external_floor)
                    .min(after_trusted)
                    .min(before);
                let admitted = ((after_trusted - next[0]) / gain).min(external);
                self.budget.revise(now, batch.external, admitted);
                batch.external = admitted;
                self.work_batch = Some(batch);
                let rest =
                    finite_or_zero(active.setpoints.energy + cfg.drift_offsets[0]).clamp(low, high);
                // Attribute only the visible, admitted drop. Neither a rejected
                // external request nor a saturated pulse may reappear later.
                slow_fatigue = (slow_fatigue + (before - next[0]) * (slow_gain / gain))
                    .min((rest - next[0]).max(0.0));
            }
        } else {
            slow_fatigue = 0.0;
            let roots: [f64; 4] = previous.root_drives.into();
            impulses[0] = (impulses[0] - trusted.min(high - low)).max(-f64::MAX);
            next = step_dcbf_exact(roots, impulses, dt, &active);
            let charge = requested.min(high - low).min(available);
            if charge > 0.0 {
                let before = next[0];
                impulses[0] = (impulses[0] - charge).max(-f64::MAX);
                let projected = step_dcbf_exact(roots, impulses, dt, &active)[0];
                next[0] = projected.max(external_floor.min(before)).min(before);
                self.budget.charge(now, (before - next[0]).min(charge));
            }
        }
        let root_drives = RootDrives::from(next);
        let intensity = previous
            .emotion_traces
            .iter()
            .map(|trace| {
                let elapsed = now.elapsed_since(trace.created_mono_ms) as f64;
                finite_or_zero(trace.initial_intensity).clamp(0.0, 1.0)
                    * (-elapsed / trace.half_life_ms.max(1) as f64).exp2()
            })
            .fold(0.0, f64::max);
        self.writer.publish(MindState {
            slow_fatigue,
            agency: previous.agency.clone(),
            interactions: previous.interactions.clone(),
            root_drives,
            modulators: derive_modulators(root_drives, &active, intensity),
            emotion_traces: Arc::clone(&previous.emotion_traces),
            temporal_goals: Arc::clone(&previous.temporal_goals),
            updated_mono_ms: now,
        });
    }

    pub(crate) fn set_affective_context(
        &mut self,
        traces: Arc<[EmotionTrace]>,
        goals: Arc<[TemporalGoal]>,
    ) {
        let mut next = (*self.reader.load()).clone();
        next.emotion_traces = traces;
        next.temporal_goals = goals;
        self.writer.publish(next);
    }

    pub fn ingress(&self) -> MindIngress {
        self.ingress.clone()
    }

    pub fn with_checkpoint_sink(
        mut self,
        sink: impl Fn(MindCheckpoint) -> BoxFuture<'static, Result<(), PcsError>>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        self.checkpoint_sink = Some(Arc::new(sink));
        self
    }

    /// Stored trace intensities are normalized at the checkpoint wall time.
    pub fn restore_from_checkpoint(
        saved: &MindCheckpoint,
        now_wall: UnixMs,
        now: MonoMs,
        prior: &DynamicsPrior,
    ) -> MindState {
        let elapsed = now_wall.0.saturating_sub(saved.saved_unix_ms.0).max(0) as f64;
        let (roots, slow_fatigue) = evolve(
            saved.root_drives,
            saved.slow_fatigue,
            [0.0; 4],
            elapsed / 1000.0,
            prior,
        );
        let drives = roots.into();
        let traces = decay_traces(&saved.emotion_traces, now, |_| elapsed);
        let intensity = traces
            .iter()
            .map(|t| t.initial_intensity)
            .fold(0.0, f64::max);
        MindState {
            slow_fatigue,
            agency: saved.agency.clone(),
            interactions: saved.interactions.clone(),
            root_drives: drives,
            modulators: derive_modulators(drives, prior, intensity),
            emotion_traces: traces.into(),
            temporal_goals: saved
                .temporal_goals
                .iter()
                .cloned()
                .map(|mut g| {
                    if prior.motivation.is_some() {
                        g.initialize(saved.saved_unix_ms);
                        g.refresh(now_wall);
                    }
                    g
                })
                .collect::<Vec<_>>()
                .into(),
            updated_mono_ms: now,
        }
    }
    pub fn checkpoint(&self, now: MonoMs, wall: UnixMs) -> MindCheckpoint {
        let state = self.reader.load();
        let (root_drives, slow_fatigue) = if fatigue_config(&self.prior).is_some() {
            let dt = now.elapsed_since(state.updated_mono_ms) as f64 / 1_000.0;
            let (roots, slow) = evolve(
                state.root_drives,
                state.slow_fatigue,
                [0.; 4],
                dt,
                &self.active_prior(dt),
            );
            (roots.into(), slow)
        } else {
            (state.root_drives, 0.0)
        };
        MindCheckpoint {
            slow_fatigue,
            agency: state.agency.clone(),
            interactions: state.interactions.clone(),
            root_drives,
            emotion_traces: decay_traces(&state.emotion_traces, now, |t| {
                now.elapsed_since(t.created_mono_ms) as f64
            }),
            temporal_goals: state.temporal_goals.to_vec(),
            saved_unix_ms: wall,
        }
    }
    async fn save(&mut self, clock: &dyn TimeSource) -> Result<(), PcsError> {
        if let Some(sink) = &self.checkpoint_sink {
            sink(self.checkpoint(clock.mono_now(), clock.unix_now())).await?;
        }
        Ok(())
    }
    pub fn register_arena_source(&mut self, cap: &ArenaCap, label: &SecurityLabel, now: MonoMs) {
        self.observe(cap, label, now);
    }
    #[cfg(test)]
    pub(crate) fn observe_percept(&mut self, cap: &ArenaCap, percept: &StampedPercept) {
        if cap.key() == &percept.arena_key && percept.origin_class == PerceptOriginClass::External {
            self.external(cap, &percept.label, percept.mono_ts);
        }
    }
    fn external(&mut self, cap: &ArenaCap, label: &SecurityLabel, now: MonoMs) {
        if !label.can_flow_to(cap.clearance()) {
            return;
        }
        self.dmn_backoff.remove(cap.key());
        if self.prior.motivation.is_some() {
            // A late review of an older situation must not adopt a new purpose.
            self.pending_dmn.remove(cap.key());
            let state = self.reader.load();
            if state.agency.has_drive(cap.key(), label) {
                let mut next = (*state).clone();
                Arc::make_mut(&mut next.agency).reset_drive(cap.key(), label);
                self.writer.publish(next);
            }
        }
        self.observe(cap, label, now);
        self.last_external = self.last_external.max(now);
        if self
            .last_social
            .get(cap.key())
            .map_or(true, |at| now.elapsed_since(*at) >= 1000)
        {
            self.last_social.insert(cap.key().clone(), now);
            self.advance(now, [0.0, 0.0, 0.0, 0.008], MetabolicUsage::default());
        }
    }
    /// Only principal-private arenas reflect while idle unless the persona opts out.
    fn dmn_allowed(&self, cap: &ArenaCap) -> bool {
        !self.prior.dmn_private_only || *cap.clearance() == ConfidentialityScope::PrincipalPrivate
    }
    fn observe(&mut self, cap: &ArenaCap, label: &SecurityLabel, now: MonoMs) {
        if self.dmn_allowed(cap)
            && label.can_flow_to(cap.clearance())
            && self
                .dmn_sources
                .get(cap.key())
                .map_or(true, |s| now >= s.active_at)
        {
            self.dmn_sources.insert(
                cap.key().clone(),
                DmnSource {
                    cap: cap.clone(),
                    label: label.clone(),
                    active_at: now,
                },
            );
        }
    }
    fn add_trace(&mut self, label: &SecurityLabel, intensity: f64, now: MonoMs, summary: &str) {
        let state = self.reader.load();
        let mut traces = state.emotion_traces.to_vec();
        traces.push(EmotionTrace {
            evaluation: None,
            causal_summary: summary.into(),
            origin_label: label.clone(),
            initial_intensity: intensity,
            created_mono_ms: now,
            half_life_ms: 60_000,
        });
        traces.drain(..traces.len().saturating_sub(16));
        self.set_affective_context(traces.into(), state.temporal_goals.clone());
    }

    fn affect(&mut self, label: &SecurityLabel, score: u8, now: MonoMs, id: Uuid) {
        if !(1..=4).contains(&score) {
            return;
        }
        let strength =
            f64::from(score) / 4.0 * finite_or_zero(self.prior.stress_sensitivity).clamp(0.0, 1.0);
        if strength > 0. && self.prior.motivation.is_some() {
            self.appraise(
                now,
                label,
                id,
                None,
                [0., -0.015 * strength, 0., 0.],
                "刚才的互动",
            );
        } else if strength > 0.0 {
            self.add_trace(label, strength, now, "刚刚的互动引起了情绪波动");
            self.advance(
                now,
                [0.0, -0.015 * strength, 0.0, 0.0],
                MetabolicUsage::default(),
            );
        }
    }

    fn appraise(
        &mut self,
        now: MonoMs,
        label: &SecurityLabel,
        id: Uuid,
        goal: Option<Uuid>,
        impulse: [f64; 4],
        source: &str,
    ) {
        let state = self.reader.load();
        if state
            .emotion_traces
            .iter()
            .any(|t| t.evaluation.as_ref().is_some_and(|v| v.evidence == id))
        {
            return;
        }
        let dt = now.elapsed_since(state.updated_mono_ms) as f64 / 1000.;
        // Evaluate two branches at the same instant. The second branch alone commits.
        let (before, _) = evolve(
            state.root_drives,
            state.slow_fatigue,
            [0.; 4],
            dt,
            &self.active_prior(dt),
        );
        self.advance(now, impulse, MetabolicUsage::default());
        let after = self.reader.load();
        let actual: [f64; 4] = after.root_drives.into();
        let ideal: [f64; 4] = self.blended_setpoint.into();
        let components: [f64; 4] = std::array::from_fn(|i| {
            (ideal[i] - before[i]).powi(2) - (ideal[i] - actual[i]).powi(2)
        });
        let valence = components.iter().sum::<f64>();
        let magnitude = components.iter().map(|v| v.abs()).sum::<f64>().sqrt();
        let intensity = magnitude / (magnitude + 0.02);
        let feeling = if valence > 0. {
            "稍感释然"
        } else if valence < 0. {
            "有些不安"
        } else {
            "感受交织"
        };
        let mut traces = after.emotion_traces.to_vec();
        traces.push(EmotionTrace {
            evaluation: Some(EventValue {
                evidence: id,
                goal_id: goal,
                components,
                valence,
            }),
            causal_summary: format!("{source}，{feeling}"),
            origin_label: label.clone(),
            initial_intensity: intensity,
            created_mono_ms: after.updated_mono_ms,
            half_life_ms: 60_000 + (intensity * 840_000.) as u64,
        });
        traces.drain(..traces.len().saturating_sub(16));
        self.set_affective_context(traces.into(), after.temporal_goals.clone());
    }
    fn learn(&mut self, e: &GoalEvidence, now: MonoMs) -> bool {
        if self.prior.motivation.is_none() {
            return false;
        }
        let state = self.reader.load();
        let mut goals = state.temporal_goals.to_vec();
        let Some(goal) = goals.iter_mut().find(|g| g.progress.id == e.goal) else {
            return false;
        };
        let mut next = (*state).clone();
        if !goal.apply(e, &state.interactions, Arc::make_mut(&mut next.agency)) {
            return false;
        }
        let receipt = TelemetryEvent::GoalEvidenceApplied {
            arena_key: e.arena.clone(),
            concern_id: goal.progress.purpose.as_ref().map(|p| p.concern),
            goal_id: e.goal,
            goal_revision: goal.progress.revision,
            status: goal.progress.status,
            task_id: e.task_id,
            evidence_id: e.id,
            result: e.result,
        };
        let mut traces = state.emotion_traces.to_vec();
        if let GoalChange::Retract(id) = e.result {
            traces.retain(|t| {
                !t.evaluation
                    .as_ref()
                    .is_some_and(|v| v.evidence == id && v.goal_id == Some(e.goal))
            });
        }
        next.emotion_traces = traces.into();
        next.temporal_goals = goals.into();
        self.writer.publish(next);
        if let Some(channel) = &self.telemetry {
            channel.publish(receipt);
        }
        self.dmn_backoff.remove(&e.arena);
        let (change, name) = match e.result {
            GoalChange::Progress | GoalChange::Fulfilled => {
                ([0., 0.02, 0.03, 0.], "此前的打算有了进展")
            }
            GoalChange::Setback => ([0., -0.025, -0.03, 0.], "此前的打算遇到阻碍"),
            _ => return true,
        };
        self.appraise(now, &e.label, e.id, Some(e.goal), change, name);
        true
    }
    fn drain_ingress(&mut self) -> bool {
        let updates = std::mem::take(
            &mut *self
                .ingress
                .updates
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        let changed = !updates.external.is_empty() || !updates.affect.is_empty();
        for source in updates.external.values() {
            self.external(&source.cap, &source.label, source.active_at);
        }
        for (label, score, at, id) in updates.affect.values() {
            self.affect(label, *score, *at, *id);
        }
        changed
    }

    /// Compare reviewing one cue with waiting or continuing the best incumbent.
    fn opportunity(&self, source: &DmnSource, wall: UnixMs) -> Option<(Cue, Option<Competition>)> {
        let Some(cfg) = &self.prior.motivation else {
            return Some((Cue::Drive(0), None));
        };
        let state = self.reader.load();
        let drives: [f64; 4] = state.root_drives.into();
        let ideal: [f64; 4] = self.blended_setpoint.into();
        let gap = (1..4)
            .map(|i| (ideal[i] - drives[i]).max(0.).powi(2))
            .sum::<f64>();
        let fatigue = (ideal[0] - drives[0]).max(0.);
        let effort = cfg.activity_cost
            * (f64::from(cfg.weights[0]) + f64::from(cfg.weights[1]))
            * (1. + fatigue - cfg.rhythm_amplitude * cfg.phase(wall, self.offset_minutes));
        let key = source.cap.key();
        // Compare switching with the feasible incumbent, not an unconditional stop.
        let execution = self.execution.as_ref().map(StateReader::load);
        let running = execution
            .iter()
            .flat_map(|r| r.activities(key, &source.label))
            .filter(|(_, a)| a.phase == pcs_core::schema::ActivityPhase::Running)
            .map(|(id, _)| id)
            .collect::<Vec<_>>();
        let switch = if running.is_empty() {
            0.
        } else {
            cfg.activity_cost * f64::from(cfg.weights[1])
        };
        let band = (gap / (cfg.activity_cost * 4.).max(0.0001)).sqrt().floor() as u8;
        let drive = Cue::Drive(band);
        let mut choice = None;
        let mut scores = Competition {
            value: 0.,
            alternative: 0.,
            candidates: 0,
            effort,
            switching: switch,
        };
        let mut compare = |cue, expected| {
            scores.candidates += 1;
            if expected > scores.value {
                scores.alternative = scores.value;
                scores.value = expected;
                choice = Some(cue);
            } else if expected > scores.alternative {
                scores.alternative = expected;
            }
        };
        if band > 0 && state.agency.eligible(key, &source.label, drive) {
            compare(drive, gap * 0.5 - effort - switch);
        }
        for c in state
            .agency
            .concerns
            .iter()
            .rev()
            .filter(|c| c.visible(key, &source.label, wall) && c.revision > c.reviewed)
        {
            let cue = Cue::Concern(c.id, c.revision);
            if !state.agency.eligible(key, &source.label, cue)
                || state.temporal_goals.iter().any(|g| {
                    !g.progress.status.terminal()
                        && g.progress
                            .purpose
                            .as_ref()
                            .is_some_and(|a| a.concern == c.id)
                })
            {
                continue;
            }
            // Only an identified interpersonal concern is priced by that
            // person's availability. General exploration is unaffected.
            let availability = c.contact.as_deref().map_or(0.5, |sender| {
                state.interactions.availability(
                    key,
                    &source.label,
                    sender,
                    wall,
                    self.prior.dmn_idle_threshold_ms,
                )
            });
            let i = c.need.index();
            let deficit = (ideal[i] - drives[i]).max(0.).powi(2);
            // A thought was just deliberated. Re-use the need's own dynamics:
            // only the fraction that could have changed warrants a second look.
            // Explicit commitments and due reminders retain their own schedule.
            let age_seconds = wall.0.saturating_sub(c.updated.0).max(0) as f64 / 1000.;
            let renewed = 1. - (-age_seconds / cfg.half_life_seconds[i]).exp2();
            let expected = renewed
                * (0.01 + deficit)
                * (1. + c.preference(wall))
                * availability
                * (2. * c.prospects(wall))
                - effort
                - switch;
            compare(cue, expected);
        }
        for g in state
            .temporal_goals
            .iter()
            .filter(|g| g.visible_in(key, &source.label))
        {
            let p = &g.progress;
            if p.status != GoalStatus::Active
                || p.revision <= p.considered
                || !state
                    .agency
                    .eligible(key, &source.label, Cue::Goal(p.id, p.revision))
            {
                continue;
            }
            let chance = p
                .estimates
                .iter()
                .filter(|s| {
                    s.arena == *key
                        && !s.observations.is_empty()
                        && execution.as_ref().is_some_and(|exec| {
                            exec.action_space.get(key).is_some_and(|actions| {
                                actions.iter().any(|a| {
                                    a.action_id == s.action
                                        && a.min_integrity <= source.label.integrity
                                })
                            })
                        })
                })
                .map(|s| s.probability())
                .reduce(f64::max)
                .unwrap_or(0.5);
            let horizon = self.prior.dmn_idle_threshold_ms.max(1) as f64;
            let delay = g.due_unix_ms.map_or(0., |due| {
                horizon / (horizon + due.0.saturating_sub(wall.0).max(0) as f64)
            });
            // A fresh commitment risks losing one opportunity if deferred.
            let continuation = p
                .estimates
                .iter()
                .filter(|s| {
                    s.arena == *key
                        && !s.observations.is_empty()
                        && running.iter().any(|id| **id == s.action)
                })
                .map(|s| s.probability() * (gap + 0.01))
                .fold(0., f64::max);
            let expected = chance * (gap + 0.01 + delay) - effort - switch - continuation;
            compare(Cue::Goal(p.id, p.revision), expected);
        }
        choice.map(|cue| (cue, Some(scores)))
    }
    pub fn poll_idle(
        &mut self,
        router: &PerceptRouter,
        clock: &dyn TimeSource,
    ) -> Result<bool, PcsError> {
        let now = clock.mono_now();
        let wall = clock.unix_now();
        if self.prior.motivation.is_some() {
            let state = self.reader.load();
            if state.temporal_goals.iter().any(|g| {
                let p = &g.progress;
                !p.status.terminal()
                    && (p.expires.is_some_and(|end| end <= wall)
                        || p.retry_after.is_some_and(|at| at <= wall)
                        || (!p.due_seen && g.due_unix_ms.is_some_and(|at| at <= wall)))
            }) {
                let mut goals = state.temporal_goals.to_vec();
                for g in &mut goals {
                    if g.refresh(wall) {
                        if let Some(a) = &g.progress.arena {
                            self.dmn_backoff.remove(a);
                        }
                    }
                }
                self.set_affective_context(state.emotion_traces.clone(), goals.into());
            }
        }
        let base = self.prior.dmn_idle_threshold_ms.max(1);
        self.pending_dmn
            .retain(|_, pending| now.elapsed_since(pending.at) < base);
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let start = self.last_dmn_arena.as_ref().map_or(Unbounded, Excluded);
        let mut sources = self.dmn_sources.range((start, Unbounded)).chain(
            self.last_dmn_arena
                .iter()
                .flat_map(|last| self.dmn_sources.range((Unbounded, Included(last)))),
        );
        let Some((arena, source, choice, competition)) = sources.find_map(|(key, source)| {
            let backoff = self.dmn_backoff.get(key).copied().unwrap_or(0);
            if now.elapsed_since(source.active_at) < idle_threshold(base, backoff)
                || self.pending_dmn.contains_key(key)
                || !self.dmn_allowed(&source.cap)
            {
                return None;
            }
            self.opportunity(source, wall)
                .map(|(cue, scores)| (key, source, cue, scores))
        }) else {
            return Ok(false);
        };
        self.last_dmn_arena = Some(arena.clone());
        let state = self.reader.load();
        let content = match choice {
            Cue::Concern(id, _) => state.agency.concerns.iter().find(|c| c.id == id).map(|c| {
                format!(
                    "回想起自己尚未想清的主题 {:?}。先前想法（推测）：{:?}。可推翻、搁置或继续。",
                    c.topic, c.note
                )
            }),
            Cue::Goal(id, _) => state
                .temporal_goals
                .iter()
                .find(|g| g.progress.id == id)
                .map(|g| {
                    format!(
                        "重新衡量这件事，留意环境与停止条件。{}",
                        g.description.chars().take(240).collect::<String>()
                    )
                }),
            Cue::Drive(_) if self.prior.motivation.is_some() => Some(
                "此刻有些空闲。想想近期经历、未解之处和自己真正愿意做的事。也可以休息，不必说话。"
                    .into(),
            ),
            Cue::Drive(_)
                if self.blended_setpoint.certainty - state.root_drives.certainty >= 0.1 =>
            {
                Some("静下来核对一件尚未确认的事；没有需要处理的就安静结束，不必开口。".into())
            }
            Cue::Drive(_) => {
                Some("空下来核对先前的承诺或待办；没有需要处理的就安静结束，不必开口。".into())
            }
        };
        let Some(content) = content else {
            return Ok(false);
        };
        let percept = Percept {
            attachments: Vec::new(),
            percept_id: Uuid::now_v7(),
            sender_anchor: None,
            origin_class: PerceptOriginClass::InternalDmn,
            label: source.label.clone(),
            content,
            mono_ts: now,
            unix_ts: clock.unix_now(),
        };
        let routed = match router.route_idle(&source.cap, percept, choice) {
            Ok(frame) => frame,
            Err(e) => {
                let key = arena.clone();
                self.dmn_sources.remove(&key);
                return Err(e);
            }
        };
        if self.prior.motivation.is_some() {
            let mut next = (*state).clone();
            Arc::make_mut(&mut next.agency).reserve(arena, &source.label, choice);
            self.writer.publish(next);
            let mut offer =
                Decision::new(arena, routed.arena_seq, Some(choice), &state.temporal_goals);
            if self.outstanding_offers.len() >= 32 {
                self.outstanding_offers.pop_front();
            }
            self.outstanding_offers.push_back((
                source.cap.clone(),
                source.label.clone(),
                offer.clone(),
            ));
            offer.competition = competition;
            router
                .telemetry()
                .publish(TelemetryEvent::AgencyDecision(offer));
        }
        self.pending_dmn.insert(
            routed.arena_key.clone(),
            PendingDmn {
                cue: choice,
                cap: source.cap.clone(),
                label: source.label.clone(),
                seq: routed.arena_seq,
                at: now,
            },
        );
        if let Some(source) = self.dmn_sources.get_mut(&routed.arena_key) {
            source.active_at = now;
        }
        let sent = self
            .dmn_backoff
            .entry(routed.arena_key.clone())
            .or_insert(0);
        *sent = sent.saturating_add(1);
        Ok(true)
    }

    pub fn observe_outcome(&mut self, outcome: &VerifiedOutcome) -> bool {
        let dmn = self
            .pending_dmn
            .get(&outcome.arena_key)
            .is_some_and(|p| p.seq == outcome.trigger_seq);
        if dmn {
            self.pending_dmn.remove(&outcome.arena_key);
            if let Some(source) = self.dmn_sources.get_mut(&outcome.arena_key) {
                source.label = source.label.combine(&outcome.label);
                source.active_at = source.active_at.max(outcome.mono_ts);
            }
        }
        if self.prior.motivation.is_some() {
            // Never infer goal success or social approval from a transport receipt.
            if !outcome.succeeded
                && !outcome.cancelled
                && !outcome
                    .report
                    .as_ref()
                    .and_then(|r| r.delivery.as_ref())
                    .is_some_and(|d| d.interrupted)
            {
                self.appraise(
                    outcome.mono_ts,
                    &outcome.label,
                    outcome.task_id,
                    None,
                    [0., -0.01, -0.01, 0.],
                    "行动没有完成",
                );
            }
            return true;
        }
        let impulses = if outcome.succeeded {
            [0.0, 0.015 + if dmn { 0.03 } else { 0.0 }, 0.03, 0.01]
        } else {
            let s = finite_or_zero(self.prior.stress_sensitivity).clamp(0.0, 1.0);
            if s >= 0.1 {
                self.add_trace(
                    &outcome.label,
                    (0.35 + 0.5 * s).clamp(0.0, 1.0),
                    outcome.mono_ts,
                    "先前的行动受阻，未能按预期完成",
                );
            }
            [-0.02 * s, -0.05 * s, -0.06 * s, 0.0]
        };
        self.advance(outcome.mono_ts, impulses, MetabolicUsage::default());
        true
    }

    fn feedback(&mut self, evidence: &Feedback) -> bool {
        let mut next = (*self.reader.load()).clone();
        if self.prior.motivation.is_none() || !Arc::make_mut(&mut next.interactions).apply(evidence)
        {
            return false;
        }
        self.writer.publish(next);
        true
    }

    /// Commit consideration only for the actual signed wave. Expired
    /// reservations, withdrawn goals, mixed stimuli and stale revisions do
    /// not acquire the right to start another autonomous cycle.
    fn review(&mut self, wave: &pcs_core::schema::ConsciousWave) {
        let key = wave.arena_cap.key();
        let label = &wave.effective_label;
        let Some(last) = wave
            .trigger_tail
            .last()
            .filter(|t| t.arena_seq == wave.trigger_seq)
        else {
            return;
        };
        let state = self.reader.load();
        let pending = self
            .pending_dmn
            .get(key)
            .filter(|p| {
                p.seq == wave.trigger_seq
                    && p.cap == wave.arena_cap
                    && p.label == *label
                    && wave.trigger_tail.len() == 1
                    && last.internal
                    && last.label == *label
            })
            .map(|p| p.cue);
        let cue = pending.filter(|cue| match *cue {
            Cue::Goal(id, revision) => state.temporal_goals.iter().any(|g| {
                g.visible_in(key, label)
                    && g.progress.id == id
                    && g.progress.revision == revision
                    && g.progress.status == GoalStatus::Active
                    && g.progress.considered < revision
            }),
            Cue::Concern(id, revision) => state.agency.concerns.iter().any(|c| {
                c.id == id
                    && c.revision == revision
                    && c.reviewed < revision
                    && c.visible(key, label, self.wall)
            }),
            Cue::Drive(_) => true,
        });
        let external = wave
            .trigger_tail
            .iter()
            .all(|t| !t.internal && t.role == pcs_core::schema::TurnRole::User);
        let decision = wave.deliberation.as_ref().filter(|d| {
            if d.observation.is_some() {
                external
            } else {
                cue.is_some()
            }
        });
        let offer = if last.internal && wave.trigger_tail.len() == 1 && last.label == *label {
            self.outstanding_offers
                .iter()
                .position(|(cap, scope, d)| {
                    cap == &wave.arena_cap && scope == label && d.trigger_seq == wave.trigger_seq
                })
                .and_then(|i| self.outstanding_offers.remove(i))
                .map(|(_, _, d)| d)
        } else {
            None
        };
        if pending.is_none() && !external && offer.is_none() {
            return;
        }
        let mut trace = offer.unwrap_or_else(|| {
            Decision::new(key, wave.trigger_seq, pending, &state.temporal_goals)
        });
        trace.broadcast(wave.wave_id, wave.actions.len(), wave.deliberation.as_ref());
        if external && decision.is_none() && wave.identity.is_none() {
            self.report_decision(trace);
            return;
        }
        if !external && cue.is_none() {
            trace.disposition = Disposition::Stale;
            self.report_decision(trace);
            return;
        }
        let mut next = (*state).clone();
        let agency = Arc::make_mut(&mut next.agency);
        let mut goals = state.temporal_goals.to_vec();
        if let Some(cue) = cue {
            if !agency.settle(key, label, cue) {
                trace.disposition = Disposition::Stale;
                self.report_decision(trace);
                return;
            }
            if let Cue::Goal(id, rev) = cue {
                if let Some(g) = goals.iter_mut().find(|g| g.progress.id == id) {
                    g.progress.considered = rev;
                }
            }
        }
        if let Some(evidence) = &wave.identity {
            agency.consider_identity(evidence, &label.confidentiality, self.wall);
        }
        if let Some(d) = decision {
            let may_initiate = match cue {
                Some(Cue::Drive(_)) => true,
                Some(Cue::Concern(id, _)) => agency
                    .concerns
                    .iter()
                    .any(|c| c.id == id && c.topic == d.reflection.topic),
                _ => false,
            };
            let sender = (wave.trigger_tail.len() == 1
                && !last.internal
                && last.label == *label
                && label.integrity != pcs_core::security::IntegrityLevel::UntrustedExternal)
                .then_some(last.sender_anchor.as_deref())
                .flatten();
            // A concern appraisal is bound to its original subject. An
            // unrelated thought must not overwrite another existing topic.
            if !matches!(cue, Some(Cue::Concern(..))) || may_initiate {
                agency.adjudicate(
                    Encounter {
                        arena: key,
                        label,
                        wave: wave.wave_id,
                        now: self.wall,
                        may_initiate,
                        acted: !wave.actions.is_empty(),
                        sender,
                    },
                    d,
                    &mut goals,
                    Some(&mut trace),
                );
            }
        }
        next.temporal_goals = goals.into();
        self.writer.publish(next);
        self.report_decision(trace);
        if cue.is_some() && wave.actions.is_empty() {
            self.pending_dmn.remove(key);
        }
    }

    fn report_decision(&self, trace: Decision) {
        if let Some(channel) = &self.telemetry {
            channel.publish(TelemetryEvent::AgencyDecision(trace));
        }
    }

    fn handle_control(&mut self, event: &ControlEvent, now: MonoMs) -> bool {
        match event {
            ControlEvent::CognitiveWork { units, scale } => {
                self.advance_scaled(now, [0.; 4], *units, *scale)
            }
            ControlEvent::GoalEvidence(e) => return self.learn(e, now),
            ControlEvent::Feedback(e) => return self.feedback(e),
            // A revised intention no longer has a unique version at the task level.
            ControlEvent::Revise(r) => {
                self.issued.remove(&r.task);
                return false;
            }
            ControlEvent::TaskLifecycle(pcs_core::bus::TaskLifecycle::Started { task_id }) => {
                if let Some(pending) = self.issued.get_mut(task_id) {
                    pending.started = true;
                }
                return false;
            }
            ControlEvent::TaskLifecycle(pcs_core::bus::TaskLifecycle::Failed {
                task_id, ..
            }) => {
                // Monitor emits an outcome only if the action actually started.
                if self.issued.get(task_id).is_some_and(|p| !p.started) {
                    self.issued.remove(task_id);
                }
                return false;
            }
            ControlEvent::TaskLifecycle(pcs_core::bus::TaskLifecycle::Cancelled { task_id }) => {
                self.issued.remove(task_id);
                return false;
            }
            ControlEvent::MetabolicUsage(usage) => self.advance(now, [0.; 4], *usage),
            ControlEvent::OutcomeVerified(outcome) => {
                if let Some(pending) = self
                    .issued
                    .remove(&outcome.task_id)
                    .filter(|p| p.started && self.prior.motivation.is_some())
                {
                    let mut next = (*self.reader.load()).clone();
                    let mut changed = false;
                    // Unloading a method invalidates its in-flight attribution,
                    // even if the worker reported a fault during revocation.
                    if let Some(forecast) = pending.forecast.filter(|_| {
                        self.execution.as_ref().is_some_and(|r| {
                            r.load()
                                .methods
                                .get(&pending.attempt.arena)
                                .is_some_and(|m| m.contains_key(&pending.attempt.action))
                        })
                    }) {
                        let practice = &mut Arc::make_mut(&mut next.agency).practice;
                        changed =
                            Arc::make_mut(practice).observe(&pending.attempt, forecast, outcome);
                    }
                    if let Some(verified) = pending.attempt.verify(outcome) {
                        Arc::make_mut(&mut next.interactions).record(verified);
                        changed = true;
                    }
                    if changed {
                        self.writer.publish(next);
                    }
                }
                self.observe_outcome(outcome);
            }
            ControlEvent::ConsciousBroadcast(wave) => {
                if self.prior.motivation.is_some() {
                    self.review(wave);
                    let state = self.reader.load();
                    let execution = self.execution.as_ref().map(StateReader::load);
                    for action in &wave.actions {
                        if self.issued.len() >= 256 {
                            break;
                        }
                        self.issued.entry(action.task_id).or_insert_with(|| {
                            let attempt =
                                Attempt::issued(wave, action, self.wall, &state.interactions);
                            let forecast = execution
                                .as_ref()
                                .and_then(|s| s.methods.get(&attempt.arena)?.get(&attempt.action))
                                .map(|method| state.agency.practice.forecast(&attempt, method));
                            PendingAttempt {
                                attempt,
                                forecast,
                                started: false,
                            }
                        });
                    }
                }
                let arena = wave.arena_cap.key();
                let idle = self
                    .pending_dmn
                    .get(arena)
                    .is_some_and(|p| p.seq == wave.trigger_seq);
                // With raw ingress attached, an old plan completing after a newer
                // percept must not replace the new source or restart its idle timer.
                if !idle && !self.last_social.contains_key(arena) {
                    self.observe(&wave.arena_cap, &wave.effective_label, wave.mono_ts);
                    if wave
                        .trigger_tail
                        .iter()
                        .any(|t| t.role == pcs_core::schema::TurnRole::User)
                    {
                        self.last_external = self.last_external.max(wave.mono_ts);
                    }
                }
            }
            _ => return false,
        }
        true
    }
    pub async fn run(mut self, runtime: MindRuntime) -> Result<(), PcsError> {
        self.telemetry = Some(runtime.router.telemetry().clone());
        let mut config_changes = runtime.configuration.subscribe();
        if self
            .prior
            .motivation
            .as_ref()
            .is_some_and(|p| p.utc_offset_minutes.is_none())
        {
            self.offset_minutes = host_offset().await;
        }
        self.wall = runtime.clock.unix_now();
        let mut offset_day = self.wall.0.div_euclid(3_600_000);
        self.reconfigure(runtime.configuration.load().persona.dynamics_prior.clone());
        let mut next_tick = runtime.clock.mono_now().0.saturating_add(TICK_MS);
        let mut last_sample = runtime.clock.mono_now();
        let mut last_tick = last_sample;
        let mut last_save = last_sample;
        let mut dirty = false;
        loop {
            let now = runtime.clock.mono_now();
            self.wall = runtime.clock.unix_now();
            if now.0 >= next_tick {
                let hour = self.wall.0.div_euclid(3_600_000);
                if hour != offset_day {
                    offset_day = hour;
                    if self
                        .prior
                        .motivation
                        .as_ref()
                        .is_some_and(|p| p.utc_offset_minutes.is_none())
                    {
                        self.offset_minutes = host_offset().await;
                    }
                }
                dirty |= self.drain_ingress();
                let idle_start = MonoMs(self.last_external.0.saturating_add(60_000));
                let quiet_seconds = now.elapsed_since(last_tick.max(idle_start)) as f64 / 1000.0;
                self.advance(
                    now,
                    [
                        0.0,
                        if self.prior.motivation.is_some() {
                            0.
                        } else {
                            -0.0004 * quiet_seconds
                        },
                        0.0,
                        0.0,
                    ],
                    MetabolicUsage::default(),
                );
                last_tick = now;
                if dirty || now.elapsed_since(last_save) >= 30_000 {
                    self.save(runtime.clock.as_ref()).await?;
                    last_save = now;
                    dirty = false;
                }
                let dmn_triggered = match self.poll_idle(&runtime.router, runtime.clock.as_ref()) {
                    Ok(triggered) => triggered,
                    Err(error) => {
                        tracing::debug!(%error, "idle stimulus left the active arena scope");
                        false
                    }
                };
                if dmn_triggered || now.elapsed_since(last_sample) >= 5_000 {
                    let mind = self.reader.load();
                    runtime
                        .router
                        .telemetry()
                        .publish(TelemetryEvent::MindTick {
                            root_drives: mind.root_drives,
                            modulators: mind.modulators,
                            updated_mono_ms: mind.updated_mono_ms,
                            dmn_triggered,
                        });
                    last_sample = now;
                }
                next_tick = now.0.saturating_add(TICK_MS);
            }
            tokio::select! {
                biased;
                () = runtime.shutdown.cancelled() => break,
                changed = config_changes.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    self.advance(runtime.clock.mono_now(), [0.0; 4], MetabolicUsage::default());
                    self.reconfigure(runtime.configuration.load().persona.dynamics_prior.clone());
                }
                event = runtime.control.recv() => match event {
                    Some(event) => dirty |= self.handle_control(&event, runtime.clock.mono_now()),
                    None => break,
                },
                () = self.ingress.ready.notified() => dirty |= self.drain_ingress(),
                () = runtime.clock.sleep(Duration::from_millis(next_tick.saturating_sub(now.0))) => {},
            }
        }
        self.drain_ingress();
        while let Some(event) = runtime.control.try_recv() {
            self.handle_control(&event, runtime.clock.mono_now());
        }
        self.advance(
            runtime.clock.mono_now(),
            [0.0; 4],
            MetabolicUsage::default(),
        );
        self.save(runtime.clock.as_ref()).await
    }
}

// Resolve the host zone off the executor using the already bundled local-time provider.
async fn host_offset() -> i32 {
    tokio::task::spawn_blocking(|| {
        rusqlite::Connection::open_in_memory()
            .and_then(|db| {
                db.query_row(
                    "SELECT (strftime('%s','now','localtime')-strftime('%s','now'))/60",
                    [],
                    |row| row.get::<_, i32>(0),
                )
            })
            .unwrap_or_default()
    })
    .await
    .unwrap_or_default()
}
fn decay_traces(
    traces: &[EmotionTrace],
    now: MonoMs,
    age: impl Fn(&EmotionTrace) -> f64,
) -> Vec<EmotionTrace> {
    traces
        .iter()
        .filter(|t| t.half_life_ms > 0)
        .filter_map(|t| {
            let amplitude = finite_or_zero(t.initial_intensity).clamp(0.0, 1.0)
                * (-age(t) / t.half_life_ms as f64).exp2();
            (amplitude >= 0.02).then(|| EmotionTrace {
                created_mono_ms: now,
                initial_intensity: amplitude,
                ..t.clone()
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    mod continuity;
    use super::*;
    use pcs_core::{
        clock::{TokioWallClock, UnixMs},
        security::{create_arena_registry, ConfidentialityScope, IntegrityLevel},
        state::create_state_slot,
    };
    use proptest::prelude::*;
    use std::{num::NonZeroUsize, sync::Mutex};

    fn prior() -> DynamicsPrior {
        DynamicsPrior {
            motivation: None,
            eps_min: DEFAULT_MIN,
            eps_max: DEFAULT_MAX,
            gamma_0: DEFAULT_GAMMA,
            alpha_cbf: DEFAULT_ALPHA,
            dmn_idle_threshold_ms: 180_000,
            dmn_private_only: true,
            metabolic_token_cost_scale: 0.000_02,
            external_metabolic_cap_per_min: 0.08,
            external_energy_floor: DEFAULT_EXTERNAL_FLOOR,
            stress_sensitivity: 0.40,
            setpoints: [0.78, 0.65, 0.72, 0.55].into(),
            recovery_rates: [0.015, 0.008, 0.012, 0.006].into(),
        }
    }

    fn closed_prior() -> DynamicsPrior {
        let mut p = prior();
        p.motivation = Some(pcs_core::schema::MotivationConfig {
            utc_offset_minutes: Some(480),
            ..Default::default()
        });
        p
    }

    fn fatigue_mind(weight: f64) -> MindModule {
        let mut p = closed_prior();
        if let Some(cfg) = &mut p.motivation {
            cfg.slow_fatigue_weight = weight;
        }
        let (reader, writer) = create_state_slot(MindModule::initial_state(&p, MonoMs(0)));
        MindModule::new(reader, writer, p)
    }

    fn work(mind: &mut MindModule, at_ms: u64, trusted_cost: u64, external_cost: u64) {
        mind.advance(
            MonoMs(at_ms),
            [0.; 4],
            MetabolicUsage {
                trusted_cost,
                external_cost,
            },
        );
    }

    fn assert_fatigue(actual: &MindState, energy: f64, slow: f64) {
        assert!((actual.root_drives.energy - energy).abs() < 1e-12);
        assert!((actual.slow_fatigue - slow).abs() < 1e-12);
    }

    #[test]
    fn fatigue_pulse_area_and_legacy_projection() {
        let hf = std::f64::consts::LN_2 / 0.015;
        for weight in [0.0, 0.25, 1.0] {
            let mut mind = fatigue_mind(weight);
            work(&mut mind, 0, 20_000, 0);
            let fast = 0.4 * (1.0 - weight);
            let slow = 0.4 * weight * hf / 1800.0;
            let initial = mind.reader.load();
            assert_fatigue(&initial, 0.78 - fast - slow, slow);
            let visible_fast = 0.78 - initial.root_drives.energy - initial.slow_fatigue;
            let area = visible_fast * hf + initial.slow_fatigue * 1800.0;
            assert!((area - 0.4 * hf).abs() < 1e-12);
            for ms in [1, 10_000, 300_000, 1_800_000, 5_400_000] {
                work(&mut mind, ms, 0, 0);
                let seconds = ms as f64 / 1000.0;
                let remaining = slow * (-seconds / 1800.0).exp2();
                let energy = 0.78 - fast * (-seconds / hf).exp2() - remaining;
                assert_fatigue(&mind.reader.load(), energy, remaining);
            }
        }
        let mut legacy = fatigue_mind(0.0);
        let projected = step_dcbf_exact(
            legacy.prior.setpoints.into(),
            [-0.96, 0., 0., 0.],
            60.0,
            &legacy.prior,
        );
        work(&mut legacy, 60_000, u64::MAX, 0);
        assert_eq!(
            legacy.reader.load().root_drives,
            RootDrives::from(projected)
        );
    }

    #[test]
    fn fatigue_same_time_batches_and_ticks_share_one_work_barrier() {
        for units in [20_000, 200_000] {
            let mut batch = fatigue_mind(0.25);
            let mut split = fatigue_mind(0.25);
            for mind in [&mut batch, &mut split] {
                work(mind, 0, 12_000, 0);
            }
            for tick in 1..=120 {
                work(&mut split, tick * 1000, 0, 0);
            }
            work(&mut batch, 120_000, units, 0);
            for _ in 0..100 {
                work(&mut split, 120_000, units / 100, 0);
            }
            for at in [120_000, 150_000, 420_000, 1_920_000] {
                work(&mut batch, at, 0, 0);
                work(&mut split, at, 0, 0);
                let expected = batch.reader.load();
                assert_fatigue(
                    &split.reader.load(),
                    expected.root_drives.energy,
                    expected.slow_fatigue,
                );
            }
        }
    }

    #[test]
    fn fatigue_mixed_trust_batches_keep_the_external_floor_and_budget() {
        for trusted in [300, 1000, 200_000] {
            let mut batch = fatigue_mind(0.25);
            let mut split = fatigue_mind(0.25);
            batch.prior.external_energy_floor = 0.77;
            split.prior.external_energy_floor = 0.77;
            work(&mut batch, 0, trusted, 10_000);
            work(&mut split, 0, 0, 10_000);
            assert_eq!(split.reader.load().root_drives.energy, 0.77);
            for _ in 0..10 {
                work(&mut split, 0, trusted / 10, 0);
            }
            assert!((batch.budget.spent - split.budget.spent).abs() < 1e-12);
            for at in [0, 60_000, 300_000] {
                work(&mut batch, at, 0, 0);
                work(&mut split, at, 0, 0);
                let expected = batch.reader.load();
                assert_fatigue(
                    &split.reader.load(),
                    expected.root_drives.energy,
                    expected.slow_fatigue,
                );
            }
        }
    }

    #[test]
    fn fatigue_external_rejections_and_saturation_leave_no_debt() {
        let mut mind = fatigue_mind(0.25);
        let mut admitted = fatigue_mind(0.25);
        work(&mut mind, 0, 0, u64::MAX);
        work(&mut admitted, 0, 4_000, 0);
        assert!((mind.budget.spent - 0.08).abs() < 1e-12);
        work(&mut mind, 1, 0, u64::MAX);
        for at in [1, 60_000, 300_000] {
            work(&mut mind, at, 0, 0);
            work(&mut admitted, at, 0, 0);
            let expected = admitted.reader.load();
            assert_fatigue(
                &mind.reader.load(),
                expected.root_drives.energy,
                expected.slow_fatigue,
            );
        }
        mind.prior.external_energy_floor = 0.77;
        work(&mut mind, 310_000, 0, u64::MAX);
        let floored = mind.reader.load();
        assert_eq!(floored.root_drives.energy, 0.77);
        work(&mut mind, 310_000, 0, u64::MAX);
        assert_fatigue(&mind.reader.load(), 0.77, floored.slow_fatigue);
        for t in 1..100 {
            work(&mut mind, 310_000 + t, u64::MAX, u64::MAX);
            let state = mind.reader.load();
            assert!((DEFAULT_MIN..=DEFAULT_MAX).contains(&state.root_drives.energy));
            assert!((0.0..=0.78 - state.root_drives.energy).contains(&state.slow_fatigue));
        }
        let saturated = mind.reader.load();
        work(&mut mind, 310_099, u64::MAX, u64::MAX);
        assert_fatigue(
            &mind.reader.load(),
            saturated.root_drives.energy,
            saturated.slow_fatigue,
        );
    }

    #[test]
    fn fatigue_checkpoint_includes_unsampled_time_and_restores_once() {
        let mut mind = fatigue_mind(0.25);
        work(&mut mind, 0, 20_000, 0);
        let cp = mind.checkpoint(MonoMs(15_000), UnixMs(100_000));
        work(&mut mind, 15_000, 0, 0);
        assert_fatigue(&mind.reader.load(), cp.root_drives.energy, cp.slow_fatigue);
        for (wall, at) in [(90_000, 15_000), (100_000, 15_000), (385_000, 300_000)] {
            let restored =
                MindModule::restore_from_checkpoint(&cp, UnixMs(wall), MonoMs(0), &mind.prior);
            work(&mut mind, at, 0, 0);
            let expected = mind.reader.load();
            assert_fatigue(
                &restored,
                expected.root_drives.energy,
                expected.slow_fatigue,
            );
        }
        mind.reconfigure(closed_prior());
        let before = mind.reader.load();
        work(&mut mind, 300_000, 0, 0);
        assert_fatigue(&mind.reader.load(), before.root_drives.energy, 0.0);
    }

    #[test]
    fn p1_dual_clock_and_integrator() -> Result<(), Box<dyn std::error::Error>> {
        let p = closed_prior();
        let cfg = p.motivation.as_ref().ok_or("fixture")?;
        let initial: [f64; 4] = p.setpoints.into();
        for hours in [6, 24, 72] {
            let seconds = f64::from(hours * 3600);
            let step = step_dcbf_exact(initial, [0.; 4], seconds, &p);
            for i in 0..4 {
                let expected = initial[i]
                    + cfg.drift_offsets[i] * (1. - (-seconds / cfg.half_life_seconds[i]).exp2());
                assert!((step[i] - expected).abs() < 1e-12);
            }
            assert_eq!(
                step_dcbf_exact(initial, [0.; 4], seconds, &prior()),
                initial
            );
            let cp = MindCheckpoint {
                slow_fatigue: 0.0,
                agency: Default::default(),
                interactions: Default::default(),
                root_drives: p.setpoints,
                emotion_traces: vec![],
                temporal_goals: vec![],
                saved_unix_ms: UnixMs(1000),
            };
            let restored = MindModule::restore_from_checkpoint(
                &cp,
                UnixMs(1000 + i64::from(hours) * 3_600_000),
                MonoMs(8),
                &p,
            );
            assert_eq!(<[f64; 4]>::from(restored.root_drives), step);
            assert_eq!(
                MindModule::restore_from_checkpoint(&cp, UnixMs(-1), MonoMs(8), &p).root_drives,
                p.setpoints
            );
        }
        assert!(cfg.phase(UnixMs(7 * 3_600_000), -300) > 0.999);
        assert!(cfg.phase(UnixMs(19 * 3_600_000), 0) < -0.999);
        assert_eq!(
            cfg.phase(UnixMs(-8 * 3_600_000), 0),
            cfg.phase(UnixMs(16 * 3_600_000), 0)
        );
        assert!(
            step_dcbf_exact([f64::NAN; 4], [f64::INFINITY; 4], f64::INFINITY, &p)
                .iter()
                .all(|v| (p.eps_min..=p.eps_max).contains(v))
        );
        Ok(())
    }
    #[tokio::test(start_paused = true)]
    async fn p2_to_p7_evidence_gates_and_checkpoint() -> Result<(), Box<dyn std::error::Error>> {
        let (reg, verifier) = create_arena_registry();
        let cap = reg.mint_or_rotate("work".into(), ConfidentialityScope::PrincipalPrivate)?;
        let label = idle_label(&cap);
        let clock = TokioWallClock::new();
        let p = closed_prior();
        let (reader, writer) = create_state_slot(MindModule::initial_state(&p, clock.mono_now()));
        let mut mind = MindModule::new(reader.clone(), writer, p.clone());
        let bus = pcs_core::bus::ReliableControlBus::new(pcs_core::bus::TelemetryBroadcast::new());
        let mb = bus.subscribe("proof")?;
        let router = PerceptRouter::new(verifier, NonZeroUsize::MIN, |_| {}).with_observer(bus);
        mind.observe(&cap, &label, clock.mono_now());
        tokio::time::advance(Duration::from_millis(p.dmn_idle_threshold_ms)).await;
        assert!(!mind.poll_idle(&router, &clock)?);
        let mut goal = TemporalGoal {
            description: "finish review".into(),
            target_entity_id: None,
            origin_label: label.clone(),
            due_unix_ms: None,
            progress: pcs_core::schema::GoalProgress {
                arena: Some(cap.key().clone()),
                ..Default::default()
            },
        };
        goal.initialize(clock.unix_now());
        mind.set_affective_context(Arc::from([]), vec![goal].into());
        assert!(!mind.drain_ingress());
        assert!(mind.poll_idle(&router, &clock)?);
        assert_eq!(reader.load().temporal_goals[0].progress.considered, 0);
        tokio::time::advance(Duration::from_secs(900)).await;
        // No conscious response here. Allow exactly one retry without
        // pretending that either attempt settled this decision.
        assert!(mind.poll_idle(&router, &clock)?);
        tokio::time::advance(Duration::from_secs(900)).await;
        assert!(!mind.poll_idle(&router, &clock)?);
        assert_eq!(reader.load().temporal_goals[0].progress.considered, 0);
        let goal = reader.load().temporal_goals[0].progress.id;
        let mut e = GoalEvidence {
            goal,
            id: Uuid::now_v7(),
            revision: 1,
            label: label.clone(),
            arena: cap.key().clone(),
            at: clock.unix_now(),
            task_id: None,
            result: GoalChange::Setback,
        };
        let other = reg.mint_or_rotate("different".into(), ConfidentialityScope::Public)?;
        assert!(router.confirm_goal(&other, e.clone()).is_err());
        let now = clock.mono_now();
        let mut forged = e.clone();
        forged.label.confidentiality = ConfidentialityScope::Public;
        assert!(!mind.learn(&forged, now));
        router.confirm_goal(&cap, e.clone())?;
        assert!(mind.handle_control(mb.try_recv().ok_or("missing proof")?.as_ref(), now));
        assert!(!mind.learn(&e, now));
        let state = reader.load();
        let progress = &state.temporal_goals[0].progress;
        assert_eq!(progress.status, GoalStatus::Blocked);
        assert!(progress.estimates.is_empty());
        let trace = &state.emotion_traces[0];
        let value = trace.evaluation.as_ref().ok_or("missing appraisal")?;
        assert!(value.valence < 0. && trace.initial_intensity >= 0.2);
        assert_eq!(value.components[0], 0.);
        assert_eq!(value.evidence, e.id);
        assert!(!mind.poll_idle(&router, &clock)?);
        let receipt = VerifiedOutcome {
            task_id: Uuid::now_v7(),
            cancelled: false,
            label: label.clone(),
            arena_key: cap.key().clone(),
            trigger_seq: 3,
            report: None,
            mono_ts: now,
            unix_ts: e.at,
            succeeded: true,
        };
        mind.observe_outcome(&receipt);
        mind.observe_outcome(&VerifiedOutcome {
            cancelled: true,
            succeeded: false,
            ..receipt
        });
        assert_eq!(reader.load().root_drives, state.root_drives);
        assert_eq!(reader.load().temporal_goals[0].progress.revision, 2);
        let old = e.id;
        e.id = Uuid::now_v7();
        e.revision = 2;
        e.result = GoalChange::Retract(old);
        assert!(mind.learn(&e, now));
        assert!(reader.load().emotion_traces.is_empty());
        let mut g = reader.load().temporal_goals[0].clone();
        assert!(g.progress.estimates.is_empty());
        e.id = Uuid::now_v7();
        e.revision = 3;
        e.result = GoalChange::Wait(UnixMs(e.at.0 + 20));
        assert!(g.apply(&e, &state.interactions, &mut Default::default()));
        assert!(!g.refresh(UnixMs(e.at.0 + 19)));
        assert!(g.refresh(UnixMs(e.at.0 + 20)));
        assert_eq!(g.progress.status, GoalStatus::Active);
        e.id = Uuid::now_v7();
        e.revision = 3;
        e.result = GoalChange::Fulfilled;
        assert!(mind.learn(&e, now));
        let cp = mind.checkpoint(now, e.at);
        let restored = MindModule::restore_from_checkpoint(&cp, e.at, MonoMs(0), &p);
        let saved = &restored.temporal_goals[0].progress;
        assert_eq!(saved.id, goal);
        assert_eq!(saved.status, GoalStatus::Completed);
        assert!(saved.estimates.is_empty());
        assert!(restored.emotion_traces[0]
            .evaluation
            .as_ref()
            .is_some_and(|v| v.valence > 0.));
        assert!(!mind.poll_idle(&router, &clock)?);
        Ok(())
    }
    fn boundary_number() -> impl Strategy<Value = f64> {
        prop_oneof![
            6 => any::<u64>().prop_map(f64::from_bits),
            3 => prop::sample::select(vec![f64::NAN, f64::INFINITY, f64::NEG_INFINITY, f64::MAX, -f64::MAX, 0.02, 0.98, 0.50, 0.0]),
            2 => -2.0_f64..2.0,
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 5_000, failure_persistence: None, ..ProptestConfig::default() })]
        #[test]
        fn proptest_dcbf_arbitrary_dt_and_ieee754_zero_ulp_invariance(
            state in prop::array::uniform4(boundary_number()),
            impulse in prop::array::uniform4(boundary_number()),
            dt in prop_oneof![
                6 => (0_u64..=2_592_000_000).prop_map(|ms| ms as f64 / 1000.0),
                2 => boundary_number(),
                1 => Just(0.0),
                1 => Just(-1.0),
            ],
            label_ids in prop::array::uniform3(0_usize..12),
        ) {
            let model = prior();
            let roots = step_dcbf_exact(state, impulse, dt, &model);
            for result in roots {
                prop_assert!(result.is_finite() && (0.02..=0.98).contains(&result));
            }
            let integrity = [IntegrityLevel::UntrustedExternal, IntegrityLevel::TrustedPeer, IntegrityLevel::PrincipalVerified];
            let privacy = [
                ConfidentialityScope::Public, ConfidentialityScope::ArenaScoped("a".into()),
                ConfidentialityScope::ArenaScoped("b".into()), ConfidentialityScope::PrincipalPrivate,
            ];
            let [a, b, c] = label_ids.map(|id| SecurityLabel {
                integrity: integrity[id / 4], confidentiality: privacy[id % 4].clone(),
            });
            prop_assert_eq!(a.combine(&b), b.combine(&a));
            prop_assert_eq!(a.combine(&b.combine(&c)), a.combine(&b).combine(&c));
        }
    }

    #[test]
    fn external_metabolism_respects_rolling_budget_floor_and_prior_migration() {
        let initial = prior();
        let (reader, writer) = create_state_slot(MindModule::initial_state(&initial, MonoMs(0)));
        let mut mind = MindModule::new(reader.clone(), writer, initial.clone());
        let abusive = MetabolicUsage {
            trusted_cost: 0,
            external_cost: u64::MAX,
        };
        mind.advance(MonoMs(0), [0.0; 4], abusive);
        let after_first = reader.load().root_drives.energy;
        assert!((after_first - 0.70).abs() < 1e-12);
        mind.advance(MonoMs(1), [0.0; 4], abusive);
        assert!(reader.load().root_drives.energy >= after_first);
        mind.advance(MonoMs(1), [-0.60, 0.0, 0.0, 0.0], MetabolicUsage::default());
        let floor_input = reader.load().root_drives.energy;
        mind.advance(MonoMs(60_001), [-0.70, 0.0, 0.0, 0.0], abusive);
        let after_trusted_impulse = reader.load().root_drives.energy;
        assert!(after_trusted_impulse >= DEFAULT_MIN && floor_input < 0.7);
        let mut next = initial;
        next.setpoints.energy = 0.40;
        let before = reader.load().root_drives;
        mind.reconfigure(next);
        assert_eq!(reader.load().root_drives, before);
        mind.advance(MonoMs(61_001), [0.0; 4], MetabolicUsage::default());
        assert!((0.40..0.78).contains(&mind.blended_setpoint.energy));

        let mut near_floor = prior();
        near_floor.setpoints.energy = 0.31;
        let (reader, writer) = create_state_slot(MindModule::initial_state(&near_floor, MonoMs(0)));
        let mut floored = MindModule::new(reader.clone(), writer, near_floor);
        floored.advance(MonoMs(0), [0.0; 4], abusive);
        assert_eq!(reader.load().root_drives.energy, 0.30);
        floored.advance(MonoMs(0), [-0.20, 0.0, 0.0, 0.0], MetabolicUsage::default());
        let below_external_floor = reader.load().root_drives.energy;
        assert!(below_external_floor < 0.30);
        floored.advance(MonoMs(0), [0.0; 4], abusive);
        assert_eq!(reader.load().root_drives.energy, below_external_floor);
    }

    #[tokio::test(start_paused = true)]
    async fn idle_stimulus_and_outcome_preserve_source_taint_and_refractory() -> Result<(), PcsError>
    {
        let (registrar, verifier) = create_arena_registry();
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let writer = Arc::clone(&recorded);
        let router = PerceptRouter::new(verifier, NonZeroUsize::MIN, move |percept| {
            writer
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(percept);
        });
        let key = ArenaKey::from("room");
        let cap = registrar
            .mint_or_rotate(key.clone(), ConfidentialityScope::ArenaScoped(key.clone()))?;
        let label = SecurityLabel {
            integrity: IntegrityLevel::UntrustedExternal,
            confidentiality: cap.clearance().clone(),
        };
        let clock = TokioWallClock::new();
        let mut initial = prior();
        // A scoped arena reflects only when the persona opts out of private-only DMN.
        initial.dmn_private_only = false;
        let (reader, writer) =
            create_state_slot(MindModule::initial_state(&initial, clock.mono_now()));
        let mut mind = MindModule::new(reader, writer, initial.clone());
        mind.observe(&cap, &label, clock.mono_now());
        assert!(!mind.poll_idle(&router, &clock)?);
        tokio::time::advance(Duration::from_millis(initial.dmn_idle_threshold_ms)).await;
        assert!(mind.poll_idle(&router, &clock)?);
        let routed = recorded
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .first()
            .cloned()
            .ok_or_else(|| PcsError::Config("expected idle percept".into()))?;
        assert_eq!(routed.label, label);
        assert_eq!(routed.origin_class, PerceptOriginClass::InternalDmn);
        assert!(mind.observe_outcome(&VerifiedOutcome {
            cancelled: false,
            task_id: Uuid::nil(),
            arena_key: key,
            trigger_seq: routed.arena_seq,
            label,
            succeeded: true,
            report: None,
            mono_ts: clock.mono_now(),
            unix_ts: UnixMs(0),
        }));
        assert!(!mind.poll_idle(&router, &clock)?);
        Ok(())
    }
    #[tokio::test(start_paused = true)]
    async fn verified_impulses_stress_affect_and_checkpoint_decay() -> Result<(), PcsError> {
        let mut prior = prior();
        prior.setpoints = [0.5; 4].into();
        prior.stress_sensitivity = 0.8;
        let (reader, writer) = create_state_slot(MindModule::initial_state(&prior, MonoMs(0)));
        let mut mind = MindModule::new(reader.clone(), writer, prior.clone());
        let label = SecurityLabel {
            confidentiality: ConfidentialityScope::PrincipalPrivate,
            integrity: IntegrityLevel::UntrustedExternal,
        };
        let mut outcome = VerifiedOutcome {
            cancelled: false,
            task_id: Uuid::nil(),
            arena_key: "room".into(),
            trigger_seq: 1,
            label: label.clone(),
            succeeded: true,
            report: None,
            mono_ts: MonoMs(0),
            unix_ts: UnixMs(100),
        };
        mind.observe_outcome(&outcome);
        let after: [f64; 4] = reader.load().root_drives.into();
        assert_eq!(after, [0.5, 0.515, 0.53, 0.51]);
        outcome.succeeded = false;
        mind.observe_outcome(&outcome);
        let failed = reader.load();
        for (value, want) in <[f64; 4]>::from(failed.root_drives)
            .into_iter()
            .zip([0.484, 0.475, 0.482, 0.51])
        {
            assert!((value - want).abs() < 1e-10);
        }
        assert_eq!(failed.emotion_traces[0].origin_label, label);
        assert_eq!(failed.emotion_traces[0].initial_intensity, 0.75);
        mind.affect(&label, 4, MonoMs(0), Uuid::now_v7());
        assert_eq!(reader.load().emotion_traces.len(), 2);
        let saved = mind.checkpoint(MonoMs(60_000), UnixMs(60_100));
        let restored =
            MindModule::restore_from_checkpoint(&saved, UnixMs(120_100), MonoMs(7), &prior);
        assert_eq!(restored.emotion_traces[0].initial_intensity, 0.1875);
        assert_eq!(restored.emotion_traces[0].created_mono_ms, MonoMs(7));
        assert_eq!(
            <[f64; 4]>::from(restored.root_drives),
            step_dcbf_exact(saved.root_drives.into(), [0.; 4], 60., &prior)
        );
        for _ in 0..20 {
            mind.observe_outcome(&outcome);
        }
        assert_eq!(reader.load().emotion_traces.len(), 16);
        prior.stress_sensitivity = 0.;
        mind.reconfigure(prior);
        let before = reader.load();
        mind.observe_outcome(&outcome);
        assert_eq!(before.root_drives, reader.load().root_drives);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn idle_round_robin_preserves_private_source_and_throttles_social_contact(
    ) -> Result<(), PcsError> {
        let (registrar, verifier) = create_arena_registry();
        let clock = TokioWallClock::new();
        let mut prior = prior();
        prior.dmn_private_only = false;
        let (reader, writer) =
            create_state_slot(MindModule::initial_state(&prior, clock.mono_now()));
        let mut mind = MindModule::new(reader.clone(), writer, prior.clone());
        let router = PerceptRouter::new(verifier, NonZeroUsize::MIN, |_| {});
        let caps = [
            registrar.mint_or_rotate("a".into(), ConfidentialityScope::Public)?,
            registrar.mint_or_rotate("b".into(), ConfidentialityScope::PrincipalPrivate)?,
        ];
        for cap in &caps {
            mind.register_arena_source(
                cap,
                &SecurityLabel {
                    integrity: IntegrityLevel::UntrustedExternal,
                    confidentiality: cap.clearance().clone(),
                },
                clock.mono_now(),
            );
        }
        let label = SecurityLabel {
            integrity: IntegrityLevel::UntrustedExternal,
            confidentiality: ConfidentialityScope::Public,
        };
        let routed = router.route(
            &caps[0],
            Percept {
                attachments: Vec::new(),
                percept_id: Uuid::now_v7(),
                sender_anchor: Some("guest".into()),
                origin_class: PerceptOriginClass::External,
                label,
                content: "hi".into(),
                mono_ts: clock.mono_now(),
                unix_ts: clock.unix_now(),
            },
        )?;
        let original = reader.load().root_drives.affiliation;
        for _ in 0..20 {
            mind.observe_percept(&caps[0], &routed);
        }
        assert!((reader.load().root_drives.affiliation - original - 0.008).abs() < 1e-10);
        tokio::time::advance(Duration::from_millis(prior.dmn_idle_threshold_ms)).await;
        for cap in &caps {
            assert!(mind.poll_idle(&router, &clock)?);
            assert_eq!(mind.last_dmn_arena.as_ref(), Some(cap.key()));
            let emitted = router
                .drain_attention(cap.key())
                .pop()
                .ok_or_else(|| PcsError::Config("missing DMN".into()))?;
            assert_eq!(emitted.latest.label.confidentiality, *cap.clearance());
            assert_eq!(
                emitted.latest.label.integrity,
                IntegrityLevel::UntrustedExternal
            );
        }
        assert!(!mind.poll_idle(&router, &clock)?);
        Ok(())
    }
    #[tokio::test(start_paused = true)]
    async fn silent_tick_drifts_and_shutdown_flushes_queued_outcome_to_checkpoint(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::bus::{ReliableControlBus, TelemetryBroadcast};
        let clock = Arc::new(TokioWallClock::new());
        let config = crate::cortices::tests::runtime_snapshot()?;
        let prior = config.persona.dynamics_prior.clone();
        let (reader, writer) =
            create_state_slot(MindModule::initial_state(&prior, clock.mono_now()));
        let (cfg, _cfg_writer) = create_state_slot(config);
        let (store, mut saved) = tokio::sync::mpsc::unbounded_channel();
        let mut mind = MindModule::new(reader.clone(), writer, prior.clone()).with_checkpoint_sink(
            move |cp| {
                let store = store.clone();
                Box::pin(async move {
                    store
                        .send(cp)
                        .map_err(|_| PcsError::Storage("sink closed".into()))
                })
            },
        );
        let (reg, verifier) = create_arena_registry();
        let cap = reg.mint_or_rotate("room".into(), ConfidentialityScope::Public)?;
        let stop = CancellationToken::new();
        let router = PerceptRouter::new(verifier, NonZeroUsize::MIN, |_| {});
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let runtime = MindRuntime {
            configuration: cfg,
            control: bus.subscribe("test-mind")?,
            clock: clock.clone(),
            router,
            shutdown: stop.clone(),
        };
        let label = SecurityLabel {
            integrity: IntegrityLevel::TrustedPeer,
            confidentiality: ConfidentialityScope::Public,
        };
        mind.set_affective_context(
            Arc::from([]),
            vec![TemporalGoal {
                progress: Default::default(),
                description: "未完待办".into(),
                target_entity_id: None,
                origin_label: label.clone(),
                due_unix_ms: None,
            }]
            .into(),
        );
        let ingress = mind.ingress();
        let job = tokio::spawn(mind.run(runtime));
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(60)).await;
        let initial = saved.recv().await.ok_or("no periodic checkpoint")?;
        assert_eq!(initial.root_drives.certainty, prior.setpoints.certainty);
        assert_eq!(initial.temporal_goals[0].description, "未完待办");
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert!(
            (reader.load().root_drives.certainty - (prior.setpoints.certainty - 0.0004)).abs()
                < 1e-9
        );
        ingress.observe_event(cap.key(), &label, 3, clock.mono_now(), Uuid::now_v7());
        bus.publish(ControlEvent::OutcomeVerified(VerifiedOutcome {
            cancelled: false,
            task_id: Uuid::now_v7(),
            arena_key: cap.key().clone(),
            trigger_seq: 1,
            label: label.clone(),
            succeeded: false,
            report: None,
            mono_ts: clock.mono_now(),
            unix_ts: clock.unix_now(),
        }))?;
        stop.cancel();
        job.await??;
        let final_state = saved.try_recv()?;
        assert_eq!(final_state.temporal_goals[0].description, "未完待办");
        assert_eq!(final_state.emotion_traces.len(), 2);
        assert!(final_state
            .emotion_traces
            .iter()
            .all(|t| t.origin_label == label));
        Ok(())
    }

    /// The next idle stimulus fires exactly `seconds` after the previous one.
    async fn expect_idle_after(
        mind: &mut MindModule,
        router: &PerceptRouter,
        clock: &TokioWallClock,
        arena: &ArenaKey,
        seconds: u64,
    ) -> Result<(), PcsError> {
        tokio::time::advance(Duration::from_millis(seconds * 1000 - 1)).await;
        assert!(!mind.poll_idle(router, clock)?, "fired before {seconds} s");
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(mind.poll_idle(router, clock)?, "silent after {seconds} s");
        router.drain_attention(arena);
        Ok(())
    }

    fn idle_label(cap: &ArenaCap) -> SecurityLabel {
        SecurityLabel {
            integrity: IntegrityLevel::UntrustedExternal,
            confidentiality: cap.clearance().clone(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn idle_dmn_defaults_to_private_arenas_and_opt_out_restores_all() -> Result<(), PcsError>
    {
        let (registrar, verifier) = create_arena_registry();
        let clock = TokioWallClock::new();
        let prior = prior();
        assert!(prior.dmn_private_only);
        let (reader, writer) =
            create_state_slot(MindModule::initial_state(&prior, clock.mono_now()));
        let mut mind = MindModule::new(reader, writer, prior.clone());
        let router = PerceptRouter::new(verifier, NonZeroUsize::MIN, |_| {});
        let caps = [
            registrar.mint_or_rotate("public".into(), ConfidentialityScope::Public)?,
            registrar.mint_or_rotate(
                "group".into(),
                ConfidentialityScope::ArenaScoped("group".into()),
            )?,
            registrar.mint_or_rotate("private".into(), ConfidentialityScope::PrincipalPrivate)?,
        ];
        for cap in &caps {
            mind.register_arena_source(cap, &idle_label(cap), clock.mono_now());
        }
        tokio::time::advance(Duration::from_millis(prior.dmn_idle_threshold_ms)).await;
        let mut fired = Vec::new();
        while mind.poll_idle(&router, &clock)? {
            let key = mind
                .last_dmn_arena
                .clone()
                .ok_or_else(|| PcsError::Config("no arena".into()))?;
            let emitted = router
                .drain_attention(&key)
                .pop()
                .ok_or_else(|| PcsError::Config("missing DMN".into()))?;
            assert!([
                "静下来核对一件尚未确认的事；没有需要处理的就安静结束，不必开口。",
                "空下来核对先前的承诺或待办；没有需要处理的就安静结束，不必开口。",
            ]
            .contains(&emitted.latest.content.as_str()));
            fired.push(key);
        }
        assert_eq!(fired, [ArenaKey::from("private")]);

        let mut all = prior.clone();
        all.dmn_private_only = false;
        mind.reconfigure(all);
        for cap in &caps {
            mind.register_arena_source(cap, &idle_label(cap), clock.mono_now());
        }
        // The private arena has backed off once already.
        tokio::time::advance(Duration::from_millis(2 * prior.dmn_idle_threshold_ms)).await;
        let mut fired = Vec::new();
        while mind.poll_idle(&router, &clock)? {
            let key = mind
                .last_dmn_arena
                .clone()
                .ok_or_else(|| PcsError::Config("no arena".into()))?;
            router.drain_attention(&key);
            fired.push(key);
        }
        fired.sort();
        assert_eq!(
            fired,
            ["group", "private", "public"].map(ArenaKey::from).to_vec()
        );
        // Switching back filters the already registered sources again.
        mind.reconfigure(prior.clone());
        tokio::time::advance(Duration::from_millis(DMN_BACKOFF_CAP_MS)).await;
        let mut fired = Vec::new();
        while mind.poll_idle(&router, &clock)? {
            let key = mind
                .last_dmn_arena
                .clone()
                .ok_or_else(|| PcsError::Config("no arena".into()))?;
            router.drain_attention(&key);
            fired.push(key);
        }
        assert_eq!(fired, [ArenaKey::from("private")]);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn idle_backoff_doubles_to_one_hour_and_resets_on_external_percept(
    ) -> Result<(), PcsError> {
        let (registrar, verifier) = create_arena_registry();
        let clock = TokioWallClock::new();
        let prior = prior();
        let (reader, writer) =
            create_state_slot(MindModule::initial_state(&prior, clock.mono_now()));
        let mut mind = MindModule::new(reader, writer, prior.clone());
        let router = PerceptRouter::new(verifier, NonZeroUsize::MIN, |_| {});
        let cap =
            registrar.mint_or_rotate("private".into(), ConfidentialityScope::PrincipalPrivate)?;
        mind.register_arena_source(&cap, &idle_label(&cap), clock.mono_now());
        for seconds in [180, 360, 720, 1440, 2880, 3600, 3600] {
            expect_idle_after(&mut mind, &router, &clock, cap.key(), seconds).await?;
        }
        // An external percept in this arena restarts the series from the base.
        mind.observe_percept(
            &cap,
            &StampedPercept {
                observation_kind: Default::default(),
                attachments: Vec::new(),
                percept_id: Uuid::now_v7(),
                arena_key: cap.key().clone(),
                arena_seq: 100,
                sender_anchor: Some("cli:principal".into()),
                origin_class: PerceptOriginClass::External,
                label: idle_label(&cap),
                content: "回来了".into(),
                mono_ts: clock.mono_now(),
                unix_ts: clock.unix_now(),
            },
        );
        for seconds in [180, 360] {
            expect_idle_after(&mut mind, &router, &clock, cap.key(), seconds).await?;
        }
        Ok(())
    }
}
