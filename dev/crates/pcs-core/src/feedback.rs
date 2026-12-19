//! Exposure and evidence are separate. Only a verified physical result opens
//! an attempt for attribution. No text, media, or capability is persisted here.
use std::{collections::VecDeque, sync::Arc};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    clock::UnixMs,
    schema::{
        ActionEnvelope, ActionId, ConsciousWave, PerceptOriginClass, Reception, StampedPercept,
        TurnEntry, TurnRole, VerifiedOutcome,
    },
    security::{ArenaKey, IntegrityLevel, SecurityLabel},
};

const CAPACITY: usize = 128;
const SAMPLE_WINDOW: usize = 32;
const HORIZON_MS: i64 = 30 * 86_400_000;

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct InteractionHistory {
    pub attempts: VecDeque<Arc<Attempt>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Attempt {
    pub task_id: Uuid,
    pub action: ActionId,
    pub arena: ArenaKey,
    pub label: SecurityLabel,
    pub sender: Option<Arc<str>>,
    pub trigger_seq: u64,
    pub issued_at: UnixMs,
    pub observed_at: UnixMs,
    pub delivered_segments: usize,
    pub complete: bool,
    pub prediction: Prediction,
    pub revision: u64,
    pub assessment: Option<Assessment>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceSource {
    Interpretation,
    Report,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Assessment {
    pub id: Uuid,
    pub at: UnixMs,
    pub source: EvidenceSource,
    /// None denotes an explicit withdrawal. It keeps the revision fence.
    pub reception: Option<Reception>,
    pub defer_until: Option<UnixMs>,
}

#[derive(Debug, Clone)]
pub struct Feedback {
    pub task_id: Uuid,
    pub revision: u64,
    pub arena: ArenaKey,
    pub label: SecurityLabel,
    pub sender: Arc<str>,
    pub assessment: Assessment,
}

/// Brier is evaluated against the forecast made *before* the action was issued.
/// Unreported outcomes are excluded from its denominator.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct Prediction {
    pub exposed: u32,
    pub reported: u32,
    pub welcomed: u32,
    pub brier: Option<f64>,
}

impl Prediction {
    pub fn probability(self) -> f64 {
        (1. + f64::from(self.welcomed)) / (2. + f64::from(self.reported))
    }

    /// Remain in shadow until forecasts beat a neutral prior. Missing outcomes
    /// limit influence, never count as a negative. At most four salience points.
    pub fn adjustment(self) -> f64 {
        if self.reported < 2 || !self.brier.is_some_and(|v| v < 0.25) {
            return 0.;
        }
        let coverage = f64::from(self.reported) / f64::from(self.exposed.max(1));
        (0.08 * coverage * (self.probability() - 0.5)).clamp(-0.04, 0.04)
    }
}

fn anchor(sender: Option<&str>, label: &SecurityLabel) -> Option<Arc<str>> {
    sender
        .filter(|s| {
            label.integrity >= IntegrityLevel::TrustedPeer
                && !s.trim().is_empty()
                && s.chars().count() <= 256
        })
        .map(Arc::from)
}

impl Attempt {
    pub fn issued(
        wave: &ConsciousWave,
        action: &ActionEnvelope,
        now: UnixMs,
        history: &InteractionHistory,
    ) -> Self {
        let label = wave
            .trigger_tail
            .iter()
            .fold(wave.effective_label.clone(), |l, t| l.combine(&t.label));
        let arena = wave.arena_cap.key().clone();
        // A merged batch, even one with just one named participant, is not
        // necessarily an unambiguous address to that participant.
        let sender = match wave.trigger_tail.as_ref() {
            [t] if t.role == TurnRole::User
                && !t.internal
                && t.label == label
                && t.arena_seq == wave.trigger_seq =>
            {
                anchor(t.sender_anchor.as_deref(), &label)
            }
            _ => None,
        };
        let prediction = sender.as_ref().map_or_else(Prediction::default, |s| {
            history.predict(&arena, &label, s, &action.action_id, now)
        });
        Self {
            task_id: action.task_id,
            action: action.action_id.clone(),
            arena,
            label,
            sender,
            trigger_seq: wave.trigger_seq,
            issued_at: now,
            observed_at: now,
            delivered_segments: 0,
            complete: false,
            prediction,
            revision: 0,
            assessment: None,
        }
    }

    pub fn verify(mut self, outcome: &VerifiedOutcome) -> Option<Self> {
        let report = outcome.report.as_ref()?;
        let segments = report.delivery.as_ref().map_or(0, |d| {
            d.delivered_segments
                .iter()
                .filter(|s| !s.text.trim().is_empty())
                .count()
        });
        if outcome.task_id != self.task_id
            || outcome.trigger_seq != self.trigger_seq
            || outcome.arena_key != self.arena
            || outcome.label != self.label
            || (segments == 0 && report.tool_output.is_none())
        {
            return None;
        }
        self.observed_at = outcome.unix_ts;
        self.delivered_segments = segments;
        self.complete = outcome.succeeded
            && !outcome.cancelled
            && !report.delivery.as_ref().is_some_and(|d| d.interrupted);
        Some(self)
    }

    fn in_scope(&self, arena: &ArenaKey, label: &SecurityLabel, sender: &str, now: UnixMs) -> bool {
        self.arena == *arena
            && self.label == *label
            && self.sender.as_deref() == Some(sender)
            && self.complete
            && self.delivered_segments > 0
            && (0..=HORIZON_MS).contains(&now.0.saturating_sub(self.observed_at.0))
    }
}

impl InteractionHistory {
    pub fn get(&self, task: Uuid) -> Option<&Attempt> {
        self.attempts
            .iter()
            .find(|a| a.task_id == task)
            .map(AsRef::as_ref)
    }

    pub fn record(&mut self, attempt: Attempt) {
        if self.get(attempt.task_id).is_none() {
            self.attempts.push_back(Arc::new(attempt));
            self.attempts
                .drain(..self.attempts.len().saturating_sub(CAPACITY));
        }
    }

    pub fn predict(
        &self,
        arena: &ArenaKey,
        label: &SecurityLabel,
        sender: &str,
        action: &ActionId,
        now: UnixMs,
    ) -> Prediction {
        let mut stats = Prediction::default();
        let mut squared = 0.;
        for a in self
            .attempts
            .iter()
            .rev()
            .filter(|a| a.action == *action && a.in_scope(arena, label, sender, now))
            .take(SAMPLE_WINDOW)
        {
            stats.exposed += 1;
            if let Some(r) = a
                .assessment
                .as_ref()
                .filter(|r| r.source == EvidenceSource::Report && r.at <= now)
                .and_then(|r| r.reception)
            {
                let yes = u32::from(r == Reception::Welcome);
                stats.reported += 1;
                stats.welcomed += yes;
                squared += (a.prediction.probability() - f64::from(yes)).powi(2);
            }
        }
        if stats.reported != 0 {
            stats.brier = Some(squared / f64::from(stats.reported));
        }
        stats
    }

    /// A temporary cost for initiating another interaction. A tentative reading
    /// decays after one silence interval. Only an explicit report can set a deadline.
    pub fn availability(
        &self,
        arena: &ArenaKey,
        label: &SecurityLabel,
        sender: &str,
        now: UnixMs,
        interval_ms: u64,
    ) -> f64 {
        let Some(r) = self
            .attempts
            .iter()
            .filter(|a| a.in_scope(arena, label, sender, now))
            .filter_map(|a| a.assessment.as_ref())
            .filter(|r| r.at <= now)
            .max_by_key(|r| r.at)
        else {
            return 0.5;
        };
        if let Some(end) = r.defer_until {
            return if now < end { 0. } else { 0.5 };
        }
        let strength = match r.source {
            EvidenceSource::Report => 0.25,
            EvidenceSource::Interpretation => 0.125,
        };
        let delta = match r.reception {
            Some(Reception::Decline) => -strength,
            Some(Reception::Welcome) => strength,
            None => 0.,
        };
        0.5 + delta * (-(now.0.abs_diff(r.at.0) as f64) / interval_ms.max(1) as f64).exp2()
    }

    /// Match a single adjacent exchange already present in the visible history.
    /// Sequence, acknowledgement time and provenance must all agree.
    pub fn candidate(
        &self,
        input: &[StampedPercept],
        frozen: &[TurnEntry],
        window_ms: u64,
    ) -> Option<&Attempt> {
        let [p] = input else { return None };
        let sender = anchor(p.sender_anchor.as_deref(), &p.label)?;
        let turn = frozen.last()?;
        if p.origin_class != PerceptOriginClass::External
            || p.content.trim().is_empty()
            || p.percept_id.is_nil()
            || turn.role != TurnRole::Assistant
            || turn.internal
            || turn.interrupted
            || turn.label != p.label
            || turn.arena_seq.checked_add(1) != Some(p.arena_seq)
            || p.unix_ts < turn.unix_ts
            || p.unix_ts.0.abs_diff(turn.unix_ts.0) > window_ms
        {
            return None;
        }
        let mut related = self.attempts.iter().filter(|a| {
            a.arena == p.arena_key && a.trigger_seq == turn.arena_seq && a.delivered_segments > 0
        });
        let a = related.next()?;
        (related.next().is_none()
            && a.revision == 0
            && a.observed_at == turn.unix_ts
            && a.in_scope(&p.arena_key, &p.label, &sender, p.unix_ts))
        .then_some(a)
    }

    pub fn apply(&mut self, e: &Feedback) -> bool {
        let r = &e.assessment;
        if r.id.is_nil()
            || self
                .attempts
                .iter()
                .any(|a| a.assessment.as_ref().is_some_and(|v| v.id == r.id))
            || (r.source == EvidenceSource::Interpretation
                && (e.revision != 0 || r.reception.is_none() || r.defer_until.is_some()))
            || r.defer_until
                .is_some_and(|t| t <= r.at || r.reception != Some(Reception::Decline))
        {
            return false;
        }
        let Some(a) = self.attempts.iter_mut().find(|a| a.task_id == e.task_id) else {
            return false;
        };
        if a.revision != e.revision
            || e.revision == u64::MAX
            || !a.in_scope(&e.arena, &e.label, &e.sender, r.at)
            || a.assessment.as_ref().is_some_and(|old| old.at > r.at)
            || (r.reception.is_none()
                && !a.assessment.as_ref().is_some_and(|v| v.reception.is_some()))
        {
            return false;
        }
        let slot = Arc::make_mut(a);
        slot.assessment = Some(r.clone());
        slot.revision += 1;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        schema::{GoalChange, GoalEvidence, GoalProgress, GoalStatus, TemporalGoal},
        security::ConfidentialityScope,
    };

    fn exposure(history: &mut InteractionHistory, sender: &str, at: i64) -> Attempt {
        let arena = ArenaKey::from("room");
        let action = ActionId::from("reply");
        let label = SecurityLabel {
            confidentiality: ConfidentialityScope::Public,
            integrity: IntegrityLevel::TrustedPeer,
        };
        let a = Attempt {
            task_id: Uuid::now_v7(),
            prediction: history.predict(&arena, &label, sender, &action, UnixMs(at)),
            arena,
            action,
            label,
            sender: Some(sender.into()),
            issued_at: UnixMs(at - 1),
            trigger_seq: 7,
            observed_at: UnixMs(at),
            complete: true,
            delivered_segments: 1,
            revision: 0,
            assessment: None,
        };
        history.record(a.clone());
        a
    }

    fn report(a: &Attempt, value: Reception) -> Feedback {
        Feedback {
            task_id: a.task_id,
            revision: 0,
            arena: a.arena.clone(),
            label: a.label.clone(),
            sender: a.sender.clone().unwrap_or_default(),
            assessment: Assessment {
                id: Uuid::now_v7(),
                at: a.observed_at,
                source: EvidenceSource::Report,
                reception: Some(value),
                defer_until: None,
            },
        }
    }

    #[test]
    fn independent_receipts_not_progress_decide_the_denominator() {
        let mut agency = Default::default();
        let mut history = InteractionHistory::default();
        let a = exposure(&mut history, "peer", 10);
        let mut g = TemporalGoal {
            progress: GoalProgress {
                arena: Some(a.arena.clone()),
                ..Default::default()
            },
            origin_label: a.label.clone(),
            target_entity_id: None,
            description: "condition".into(),
            due_unix_ms: None,
        };
        g.initialize(UnixMs(1));
        let mut e = GoalEvidence {
            goal: g.progress.id,
            revision: 1,
            id: Uuid::now_v7(),
            task_id: None,
            arena: a.arena.clone(),
            label: a.label.clone(),
            at: UnixMs(15),
            result: GoalChange::Progress,
        };
        for _ in 0..3 {
            assert!(g.apply(&e, &history, &mut agency));
            e.revision += 1;
            e.id = Uuid::now_v7();
        }
        assert!(g.progress.estimates.is_empty());
        e.result = GoalChange::Setback;
        e.task_id = Some(Uuid::now_v7());
        assert!(!g.apply(&e, &history, &mut agency));
        e.task_id = Some(a.task_id);
        assert!(g.apply(&e, &history, &mut agency));
        assert_eq!(g.progress.estimates[0].probability(), 1. / 3.);
        let old = e.id;
        e.result = GoalChange::Fulfilled;
        e.revision += 1;
        e.id = Uuid::now_v7();
        assert!(!g.apply(&e, &history, &mut agency));
        e.task_id = None;
        e.result = GoalChange::Retract(old);
        assert!(g.apply(&e, &history, &mut agency));
        assert_eq!(g.progress.status, GoalStatus::Active);
        e.id = Uuid::now_v7();
        e.revision += 1;
        e.result = GoalChange::Fulfilled;
        e.task_id = Some(a.task_id);
        assert!(g.apply(&e, &history, &mut agency));
        assert_eq!(g.progress.estimates[0].probability(), 2. / 3.);
        assert_eq!(g.progress.credits.len(), 1);
        assert_eq!(g.progress.status, GoalStatus::Completed);
        assert!(!g.apply(&e, &history, &mut agency));
    }

    #[test]
    fn scope_correction_and_censoring_keep_the_forecast_honest() {
        let mut h = InteractionHistory::default();
        let a = exposure(&mut h, "one", 10);
        let b = exposure(&mut h, "two", 11);
        let mut r = report(&a, Reception::Decline);
        r.sender = "two".into();
        assert!(!h.apply(&r));
        r.sender = "one".into();
        r.label.integrity = IntegrityLevel::PrincipalVerified;
        assert!(!h.apply(&r));
        r.label = a.label.clone();
        r.arena = "other".into();
        assert!(!h.apply(&r));
        r.arena = a.arena.clone();
        r.assessment.source = EvidenceSource::Interpretation;
        assert!(h.apply(&r));
        assert!(!h.apply(&r));
        let predict = |h: &InteractionHistory, s: &str| {
            h.predict(&a.arena, &a.label, s, &a.action, UnixMs(20))
        };
        let availability = |h: &InteractionHistory, s: &str| {
            h.availability(&a.arena, &a.label, s, UnixMs(20), 100)
        };
        assert_eq!(predict(&h, "one").reported, 0);
        assert!(availability(&h, "one") < 0.5);
        assert_eq!(availability(&h, "two"), 0.5);
        assert_eq!(predict(&h, "two").brier, None);
        r.assessment.source = EvidenceSource::Report;
        r.revision = 1;
        r.assessment.id = Uuid::now_v7();
        r.assessment.defer_until = Some(UnixMs(40));
        assert!(h.apply(&r));
        assert_eq!(availability(&h, "one"), 0.);
        assert_eq!(
            h.availability(&a.arena, &a.label, "one", UnixMs(40), 100),
            0.5
        );
        assert_eq!(predict(&h, "one").adjustment(), 0.);
        assert!(!h.apply(&r));
        r.assessment.defer_until = None;
        r.assessment.reception = None;
        r.assessment.id = Uuid::now_v7();
        r.revision = 2;
        assert!(h.apply(&r));
        assert_eq!(predict(&h, "one").reported, 0);
        assert_eq!(predict(&h, "one").exposed, 1);
        assert_eq!(availability(&h, "one"), 0.5);
        assert!(h.apply(&report(&b, Reception::Welcome)));
        let c = exposure(&mut h, "two", 14);
        assert_eq!(c.prediction.probability(), 2. / 3.);
        assert!(h.apply(&report(&c, Reception::Welcome)));
        let good = predict(&h, "two");
        assert_eq!(good.welcomed, 2);
        assert!(good.brier.is_some_and(|v| (v - 13. / 72.).abs() < 1e-10));
        assert!((good.adjustment() - 0.02).abs() < 1e-10);
        let _ = exposure(&mut h, "two", 16);
        let unknown = predict(&h, "two");
        assert_eq!(unknown.probability(), good.probability());
        assert!(unknown.adjustment() < good.adjustment());
        assert_eq!(predict(&h, "one").adjustment(), 0.);
        assert_eq!(
            h.predict(&a.arena, &a.label, "two", &"other".into(), UnixMs(20))
                .exposed,
            0
        );
        assert_eq!(
            h.predict(
                &a.arena,
                &a.label,
                "two",
                &a.action,
                UnixMs(HORIZON_MS + 21)
            )
            .exposed,
            0
        );
    }

    #[test]
    fn unique_adjacent_turn_required_and_partial_delivery_not_credited() {
        let mut h = InteractionHistory::default();
        let a = exposure(&mut h, "one", 10);
        let turn = TurnEntry {
            observation_kind: Default::default(),
            observation: None,
            label: a.label.clone(),
            role: TurnRole::Assistant,
            arena_seq: 7,
            content: "ok".into(),
            attachments: vec![],
            sender_anchor: None,
            internal: false,
            interrupted: false,
            unix_ts: UnixMs(10),
        };
        let mut frame = StampedPercept {
            observation_kind: Default::default(),
            label: a.label.clone(),
            arena_key: a.arena.clone(),
            arena_seq: 8,
            origin_class: PerceptOriginClass::External,
            percept_id: Uuid::now_v7(),
            sender_anchor: Some("one".into()),
            content: "response".into(),
            attachments: vec![],
            mono_ts: crate::clock::MonoMs(11),
            unix_ts: UnixMs(11),
        };
        let matched = |h: &InteractionHistory, input: &[StampedPercept]| {
            h.candidate(input, std::slice::from_ref(&turn), 10)
                .is_some()
        };
        assert!(matched(&h, std::slice::from_ref(&frame)));
        assert!(!matched(&h, &[frame.clone(), frame.clone()]));
        frame.sender_anchor = Some("two".into());
        assert!(!matched(&h, std::slice::from_ref(&frame)));
        frame.sender_anchor = Some("one".into());
        frame.arena_seq += 1;
        assert!(!matched(&h, std::slice::from_ref(&frame)));
        frame.arena_seq -= 1;
        let b = exposure(&mut h, "one", 10);
        assert!(!matched(&h, std::slice::from_ref(&frame)));
        Arc::make_mut(&mut h.attempts[1]).complete = false;
        assert!(!h.apply(&report(&b, Reception::Welcome)));
        for i in 0..CAPACITY {
            exposure(&mut h, "bounded", 20 + i as i64);
        }
        assert_eq!(h.attempts.len(), CAPACITY);
        assert!(h.get(a.task_id).is_none());
    }
}
