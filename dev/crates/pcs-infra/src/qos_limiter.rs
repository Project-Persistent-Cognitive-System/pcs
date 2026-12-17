//! Two FIFO classes sharing one physical semaphore.

use std::{
    collections::{BTreeMap, VecDeque},
    future::pending,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use pcs_core::{error::PcsError, schema::QoSConfig};
use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

pub use pcs_core::schema::QoSClass;

struct Background {
    preempt: CancellationToken,
    requested: bool,
}

#[derive(Default)]
struct Schedule {
    next_id: u64,
    realtime: VecDeque<u64>,
    background: VecDeque<u64>,
    active_background: BTreeMap<u64, Background>,
}

impl Schedule {
    fn queue(&mut self, class: QoSClass) -> &mut VecDeque<u64> {
        match class {
            QoSClass::Realtime => &mut self.realtime,
            QoSClass::Background => &mut self.background,
        }
    }
}

struct Shared {
    permits: Arc<Semaphore>,
    schedule: Mutex<Schedule>,
    changed: Notify,
    unreserved: usize,
    preempt_wait: Duration,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Schedule> {
        self.schedule.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[derive(Clone)]
pub struct TieredQoSLimiter(Arc<Shared>);

impl TieredQoSLimiter {
    pub fn new(maximum: usize, reserved: usize, preempt_wait: Duration) -> Result<Self, PcsError> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&maximum)
            || Instant::now().checked_add(preempt_wait).is_none()
        {
            return Err(PcsError::Config(
                "invalid QoS permit count or preemption delay".into(),
            ));
        }
        Ok(Self(Arc::new(Shared {
            permits: Arc::new(Semaphore::new(maximum)),
            schedule: Mutex::new(Schedule::default()),
            changed: Notify::new(),
            unreserved: maximum.saturating_sub(reserved),
            preempt_wait,
        })))
    }

    pub fn from_config(config: &QoSConfig) -> Result<Self, PcsError> {
        Self::new(
            config.max_concurrent_requests,
            config.realtime_reserved_slots,
            Duration::from_millis(config.preempt_wait_ms),
        )
    }

    #[cfg(test)]
    pub(crate) fn available_permits(&self) -> usize {
        self.0.permits.available_permits()
    }

    pub async fn acquire(
        &self,
        class: QoSClass,
        cancel: &CancellationToken,
    ) -> Result<QoSPermitGuard, PcsError> {
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        let deadline = Instant::now()
            .checked_add(self.0.preempt_wait)
            .ok_or_else(|| PcsError::Config("QoS deadline is out of range".into()))?;
        let mut ticket = Ticket::join(&self.0, class)?;
        loop {
            let changed = self.0.changed.notified();
            if cancel.is_cancelled() {
                return Err(cancelled());
            }
            match ticket.schedule(deadline) {
                Decision::Admitted(guard) => return Ok(guard),
                Decision::Wait { until, preempt } => {
                    if let Some(preempt) = preempt {
                        preempt.cancel();
                    }
                    tokio::select! {
                        biased;
                        () = cancel.cancelled() => return Err(cancelled()),
                        () = changed => {},
                        () = wait_for(until) => {},
                    }
                }
            }
        }
    }
}

fn cancelled() -> PcsError {
    PcsError::Cancelled("request cancelled while waiting for a QoS slot".into())
}

async fn wait_for(until: Option<Instant>) {
    if let Some(deadline) = until {
        tokio::time::sleep_until(deadline).await;
    } else {
        pending().await
    }
}

struct Ticket<'a> {
    shared: &'a Arc<Shared>,
    class: QoSClass,
    id: u64,
    queued: bool,
    requested: bool,
}

enum Decision {
    Admitted(QoSPermitGuard),
    Wait {
        until: Option<Instant>,
        preempt: Option<CancellationToken>,
    },
}

impl<'a> Ticket<'a> {
    fn join(shared: &'a Arc<Shared>, class: QoSClass) -> Result<Self, PcsError> {
        let mut state = shared.lock();
        let id = state.next_id;
        state.next_id = id
            .checked_add(1)
            .ok_or_else(|| PcsError::Cancelled("QoS ticket sequence exhausted".into()))?;
        state.queue(class).push_back(id);
        Ok(Self {
            shared,
            class,
            id,
            queued: true,
            requested: false,
        })
    }

    fn schedule(&mut self, deadline: Instant) -> Decision {
        let mut state = self.shared.lock();
        let head = state.realtime.front().or_else(|| state.background.front());
        if head != Some(&self.id) {
            return Decision::Wait {
                until: None,
                preempt: None,
            };
        }
        if let Ok(permit) = Arc::clone(&self.shared.permits).try_acquire_owned() {
            state.queue(self.class).pop_front();
            self.queued = false;
            let preempt = CancellationToken::new();
            #[cfg(test)]
            let borrowed = self.class == QoSClass::Background
                && state.active_background.len() >= self.shared.unreserved;
            if self.class == QoSClass::Background {
                state.active_background.insert(
                    self.id,
                    Background {
                        preempt: preempt.clone(),
                        requested: false,
                    },
                );
            }
            drop(state);
            self.shared.changed.notify_waiters();
            return Decision::Admitted(QoSPermitGuard {
                shared: Arc::clone(self.shared),
                permit: Some(permit),
                background_id: (self.class == QoSClass::Background).then_some(self.id),
                preempt,
                #[cfg(test)]
                borrowed,
            });
        }

        if self.class != QoSClass::Realtime || self.requested {
            return Decision::Wait {
                until: None,
                preempt: None,
            };
        }
        if Instant::now() < deadline {
            return Decision::Wait {
                until: Some(deadline),
                preempt: None,
            };
        }
        if state
            .active_background
            .values()
            .any(|request| request.requested)
        {
            return Decision::Wait {
                until: None,
                preempt: None,
            };
        }
        // Earlier live background calls fit in the ordinary slots. Only the
        // remaining live calls are borrowing, even after older calls leave.
        let preempt = state
            .active_background
            .values_mut()
            .nth(self.shared.unreserved)
            .map(|loan| {
                loan.requested = true;
                self.requested = true;
                loan.preempt.clone()
            });
        Decision::Wait {
            until: None,
            preempt,
        }
    }
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        if self.queued {
            self.shared
                .lock()
                .queue(self.class)
                .retain(|id| *id != self.id);
            self.shared.changed.notify_waiters();
        }
    }
}

/// Hold this for the entire physical HTTP request or response stream.
pub struct QoSPermitGuard {
    shared: Arc<Shared>,
    permit: Option<OwnedSemaphorePermit>,
    background_id: Option<u64>,
    preempt: CancellationToken,
    #[cfg(test)]
    borrowed: bool,
}

impl QoSPermitGuard {
    pub fn preempt_token(&self) -> CancellationToken {
        self.preempt.child_token()
    }

    #[cfg(test)]
    pub(crate) fn borrowed_at_admission(&self) -> bool {
        self.borrowed
    }
}

impl Drop for QoSPermitGuard {
    fn drop(&mut self) {
        let mut state = self.shared.lock();
        if let Some(id) = self.background_id {
            state.active_background.remove(&id);
        }
        // Return the underlying slot before signalling either admission queue.
        drop(self.permit.take());
        drop(state);
        self.shared.changed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use tokio::sync::oneshot;

    #[tokio::test(start_paused = true)]
    async fn test_qos_limiter_work_conserving_and_realtime_preemption(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let limiter = TieredQoSLimiter::new(1, 1, Duration::from_millis(80))?;
        let running = Arc::new(AtomicUsize::new(0));
        let background = limiter
            .acquire(QoSClass::Background, &CancellationToken::new())
            .await?;
        let preempted = background.preempt_token();
        assert!(background.borrowed_at_admission());
        assert_eq!(running.fetch_add(1, Ordering::SeqCst), 0);
        let rt_limiter = limiter.clone();
        let current = Arc::clone(&running);
        let (started_tx, started_rx) = oneshot::channel();
        let realtime = tokio::spawn(async move {
            let _ = started_tx.send(());
            let permit = rt_limiter
                .acquire(QoSClass::Realtime, &CancellationToken::new())
                .await?;
            assert_eq!(current.fetch_add(1, Ordering::SeqCst), 0);
            assert_eq!(current.fetch_sub(1, Ordering::SeqCst), 1);
            drop(permit);
            Ok::<_, PcsError>(())
        });
        started_rx.await?;
        tokio::time::advance(Duration::from_millis(79)).await;
        assert!(!preempted.is_cancelled());
        tokio::time::advance(Duration::from_millis(1)).await;
        tokio::time::timeout(Duration::from_millis(1), preempted.cancelled()).await?;
        assert!(!realtime.is_finished());
        assert_eq!(limiter.available_permits(), 0);
        assert_eq!(running.load(Ordering::SeqCst), 1);
        assert_eq!(running.fetch_sub(1, Ordering::SeqCst), 1);
        drop(background);
        tokio::time::timeout(Duration::from_millis(1), realtime).await???;
        assert_eq!(limiter.available_permits(), 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_waiter_withdraws_and_does_not_block_the_queue() -> Result<(), PcsError> {
        let limiter = TieredQoSLimiter::new(1, 1, Duration::from_millis(80))?;
        let running = limiter
            .acquire(QoSClass::Background, &CancellationToken::new())
            .await?;
        let cancel = CancellationToken::new();
        let wait = limiter.acquire(QoSClass::Realtime, &cancel);
        let mut wait = std::pin::pin!(wait);
        assert!(tokio::time::timeout(Duration::ZERO, &mut wait)
            .await
            .is_err());
        cancel.cancel();
        assert!(matches!(wait.await, Err(PcsError::Cancelled(_))));
        assert!(!running.preempt_token().is_cancelled());
        drop(running);
        let next = limiter
            .acquire(QoSClass::Background, &CancellationToken::new())
            .await?;
        assert!(next.borrowed_at_admission());
        Ok(())
    }
}
