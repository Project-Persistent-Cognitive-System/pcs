//! Host-only quotas and monotone, untrusted effect evidence.
use super::{check, Result};
use pcs_core::security::ArenaKey;
use pcs_plugin_ipc::wire::{Evidence, Report};
use ring::digest::{digest, SHA256};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};
use tokio::time::Instant;

struct Accepted {
    instance: String,
    arena: ArenaKey,
    hash: ring::digest::Digest,
    at: Instant,
    seq: Option<u64>,
}

#[derive(Default, Clone)]
pub(super) struct Budget(Arc<Mutex<VecDeque<Accepted>>>);
impl Budget {
    // Account before ingress, including failed calls. Hot restart cannot reset a window.
    pub fn admit(&self, instance: &str, arena: &ArenaKey, bytes: &[u8]) -> Result<Option<u64>> {
        let key = digest(&SHA256, bytes);
        let mut log = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        while log
            .front()
            .is_some_and(|event| event.at.elapsed() >= Duration::from_secs(5))
        {
            log.pop_front();
        }
        if let Some(same) = log.iter().find(|a| {
            a.instance == instance && &a.arena == arena && a.hash.as_ref() == key.as_ref()
        }) {
            return same.seq.map(Some).ok_or("duplicate");
        }
        check(
            log.len() < 80
                && log.iter().filter(|a| &a.arena == arena).count() < 32
                && log.iter().filter(|a| a.instance == instance).count() < 8,
            "rate_limited",
        )?;
        log.push_back(Accepted {
            instance: instance.into(),
            arena: arena.clone(),
            hash: key,
            at: Instant::now(),
            seq: None,
        });
        Ok(None)
    }
    pub fn accepted(&self, instance: &str, arena: &ArenaKey, bytes: &[u8], seq: u64) {
        let key = digest(&SHA256, bytes);
        if let Some(item) = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter_mut()
            .find(|a| {
                a.instance == instance && &a.arena == arena && a.hash.as_ref() == key.as_ref()
            })
        {
            item.seq = Some(seq);
        }
    }
}

#[derive(Default)]
pub(super) struct EvidenceLog {
    last: Option<Report>,
    executed: u64,
    generated: u64,
    pub usage: u64,
    pub previous: Option<(u64, u64)>,
}

impl EvidenceLog {
    /// Sequence is per task. Separate watermarks prevent generation from authorizing execution.
    pub fn accept(&mut self, r: Report, revision: u64, ceiling: Option<u64>) -> Result<()> {
        if self.last.as_ref() == Some(&r) {
            return Ok(());
        }
        check(
            r.text.len() <= 4096
                && r.start < r.end
                && r.seq > 0
                && self.last.as_ref().map_or(true, |old| old.seq < r.seq),
            "evidence_order",
        )?;
        let limit = if r.revision == revision {
            ceiling
        } else {
            Some(
                self.previous
                    .filter(|(v, _)| *v == r.revision)
                    .ok_or("stale_report")?
                    .1,
            )
        };
        check(limit.map_or(true, |end| r.end <= end), "uncommitted_effect")?;
        let head = match r.evidence() {
            Evidence::Executed => &mut self.executed,
            Evidence::Generated => &mut self.generated,
            _ => return Err("evidence_type"),
        };
        check(*head == r.start, "effect_gap")?;
        *head = r.end;
        self.last = Some(r);
        Ok(())
    }
    pub fn executed(&self) -> u64 {
        self.executed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn no_promotion_or_late_effects() -> Result<()> {
        let mut log = EvidenceLog::default();
        let mut r = Report {
            seq: 1,
            revision: 1,
            end: 5,
            evidence: Evidence::Generated as i32,
            ..Default::default()
        };
        log.accept(r.clone(), 1, None)?;
        assert_eq!(log.executed(), 0);
        r.seq = 2;
        r.evidence = Evidence::Executed as i32;
        log.previous = Some((1, 5));
        log.accept(r.clone(), 2, Some(5))?;
        log.accept(r.clone(), 2, Some(5))?;
        assert_eq!(log.executed(), 5);
        r.seq = 3;
        r.start = 5;
        r.end = 6;
        assert!(log.accept(r.clone(), 2, None).is_err());
        r.revision = 2;
        assert!(log.accept(r.clone(), 2, Some(5)).is_err());
        r.evidence = 3;
        assert!(log.accept(r, 2, None).is_err());
        Ok(())
    }
    #[test]
    fn duplicate_receipt_and_global_budget() -> Result<()> {
        let budget = Budget::default();
        let a = "public".into();
        assert_eq!(budget.admit("a", &a, b"one")?, None);
        budget.accepted("a", &a, b"one", 7);
        assert_eq!(budget.admit("a", &a, b"one")?, Some(7));
        for i in 1..32u8 {
            budget.admit(&i.to_string(), &a, &[i])?;
        }
        assert!(budget.admit("x", &a, b"extra").is_err());
        assert_eq!(budget.admit("x", &"group".into(), b"extra")?, None);
        Ok(())
    }
}
