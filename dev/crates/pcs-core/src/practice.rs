//! What worked as an invocation, not what the subject values or what was achieved.
//! Runtime IDs authorize exactly one generation. The host separately attests
//! method continuity and, optionally, the interchangeable use of two methods.

use crate::{
    agency::estimate,
    clock::UnixMs,
    feedback::Attempt,
    schema::{ActionDescriptor, ExecutionState, VerifiedOutcome},
    security::{ArenaKey, SecurityLabel},
};
use serde::{Deserialize, Serialize};
use std::{borrow::Cow, collections::VecDeque, sync::Arc};
use uuid::Uuid;

const WINDOW: i64 = 3_600_000;
const HALF_LIFE: i64 = 600_000;
const HISTORY: usize = 128;
const NEIGHBORS: usize = 8;
// With two units of prior mass and at most NEIGHBORS observations,
// flipping one full-weight outcome moves the posterior by at least this
// much. Keep the continuous forecast for calibration, not for breaking
// near-ties due solely to slightly different timestamps on failures.
const RESOLUTION: f64 = 1. / (NEIGHBORS as f64 + 2.);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Method {
    pub identity: Arc<str>,
    /// Operator-approved purpose, with contract and resource constraints.
    /// None means this method is unique, not a member of a default group.
    pub equivalent: Option<Arc<str>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Trial {
    pub task: Uuid,
    pub arena: ArenaKey,
    pub label: SecurityLabel,
    pub method: Arc<str>,
    pub at: UnixMs,
    pub prior: f64,
    pub returned: bool,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Practice {
    pub trials: VecDeque<Arc<Trial>>,
}

pub struct Forecast {
    task: Uuid,
    method: Arc<str>,
    prior: f64,
}

impl Practice {
    pub fn predict(
        &self,
        arena: &ArenaKey,
        label: &SecurityLabel,
        method: &Method,
        now: UnixMs,
    ) -> f64 {
        let evidence = self
            .trials
            .iter()
            .rev()
            .filter(|s| {
                &s.arena == arena && &s.label == label && s.method == method.identity && s.at <= now
            })
            .take(NEIGHBORS)
            .map(|s| (s.at, s.returned));
        (1. + estimate(evidence, now, WINDOW, HALF_LIFE)) * 0.5
    }

    pub fn forecast(&self, attempt: &Attempt, method: &Method) -> Forecast {
        Forecast {
            task: attempt.task_id,
            method: method.identity.clone(),
            prior: self.predict(&attempt.arena, &attempt.label, method, attempt.issued_at),
        }
    }

    /// Called only for an unrevised task which reached Started and the
    /// independent monitor. The output's taint cannot become instruction or
    /// reach another scope. Retain just the fact of the transport result.
    pub fn observe(
        &mut self,
        attempt: &Attempt,
        forecast: Forecast,
        outcome: &VerifiedOutcome,
    ) -> bool {
        let (arena, label) = (&attempt.arena, &attempt.label);
        if forecast.task != attempt.task_id
            || outcome.cancelled
            || outcome.task_id != attempt.task_id
            || outcome.trigger_seq != attempt.trigger_seq
            || &outcome.arena_key != arena
            || outcome.unix_ts < attempt.issued_at
            || self.trials.iter().any(|t| t.task == outcome.task_id)
        {
            return false;
        }
        let returned = match &outcome.report {
            None if !outcome.succeeded && &outcome.label == label => false,
            Some(r)
                if outcome.succeeded
                    && r.delivery.is_none()
                    && r.tool_output.as_ref().is_some_and(|v| {
                        label.confidentiality == v.label.confidentiality
                            && outcome.label == label.combine(&v.label)
                    }) =>
            {
                true
            }
            _ => return false,
        };
        if self
            .trials
            .iter()
            .filter(|t| &t.arena == arena && &t.label == label)
            .count()
            >= HISTORY
        {
            if let Some(i) = self
                .trials
                .iter()
                .position(|t| &t.arena == arena && &t.label == label)
            {
                self.trials.remove(i);
            }
        }
        self.trials.push_back(Arc::new(Trial {
            task: outcome.task_id,
            arena: arena.clone(),
            label: label.clone(),
            method: forecast.method,
            at: outcome.unix_ts,
            prior: forecast.prior,
            returned,
        }));
        true
    }
}

impl ExecutionState {
    /// Compact only exact substitutes. Keep every independent choice, including
    /// the last available option after a failure. No embeddings or generation.
    pub fn choices<'a>(
        &'a self,
        arena: &ArenaKey,
        label: &SecurityLabel,
        practice: Option<&Practice>,
        now: UnixMs,
    ) -> Cow<'a, [ActionDescriptor]> {
        let all = self.action_space.get(arena).map_or(&[][..], Arc::as_ref);
        let methods = self.methods.get(arena);
        if methods.is_none() && all.iter().all(|a| a.min_integrity <= label.integrity) {
            return Cow::Borrowed(all);
        }
        struct Choice<'a> {
            action: &'a ActionDescriptor,
            method: Option<&'a Method>,
            probability: f64,
        }
        let mut kept: Vec<(Choice<'_>, f64)> = Vec::new();
        let mut alternatives = Vec::new();
        for action in all.iter().filter(|a| a.min_integrity <= label.integrity) {
            let method = methods.and_then(|map| map.get(&action.action_id));
            let p = method
                .zip(practice)
                .map_or(0.5, |(m, h)| h.predict(arena, label, m, now));
            let choice = Choice {
                action,
                method,
                probability: p,
            };
            if let Some(group) = method.and_then(|m| m.equivalent.as_ref()) {
                if let Some((slot, (_, peak))) = kept.iter_mut().enumerate().find(|(_, (a, _))| {
                    a.method.and_then(|m| m.equivalent.as_ref()) == Some(group)
                        && a.action.min_integrity == action.min_integrity
                        && a.action.parameters_schema == action.parameters_schema
                }) {
                    *peak = peak.max(p);
                    alternatives.push((slot, choice));
                    continue;
                }
            }
            kept.push((choice, p));
        }
        // Closeness is not transitive. Compare everyone to the same group
        // maximum, then use stable method identity independently of load order.
        for (slot, candidate) in alternatives {
            let (current, peak) = &mut kept[slot];
            if *peak - candidate.probability < RESOLUTION
                && (*peak - current.probability >= RESOLUTION
                    || candidate.method.map(|m| &m.identity) < current.method.map(|m| &m.identity))
            {
                *current = candidate;
            }
        }
        if kept.len() == all.len() && kept.iter().all(|(c, _)| c.probability >= 0.5) {
            return Cow::Borrowed(all);
        }
        Cow::Owned(
            kept.into_iter()
                .map(|(c, _)| {
                    let mut choice = c.action.clone();
                    if c.probability < 0.5 {
                        choice
                            .description
                            .push_str("（近期有调用失败，未判定永久不可用）");
                    }
                    choice
                })
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests;
