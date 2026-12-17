//! Correlate signed action expectations with terminal, observed results.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

use pcs_core::{
    bus::{ControlEvent, ReliableControlBus, SubscriberMailbox, TaskLifecycle, TelemetryEvent},
    clock::TimeSource,
    error::PcsError,
    schema::{ActionExecutionReport, VerifiedOutcome},
    security::{ArenaCap, SecurityLabel},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::actuation::{
    builtins::{SPEECH_ACTION, TOOL_PREFIX},
    flush_events, BUS_RETRY,
};

struct Expectation {
    wave_id: Uuid,
    cap: ArenaCap,
    label: SecurityLabel,
    trigger_seq: u64,
    started: bool,
    speech: bool,
    consumed: usize,
    tool: bool,
}

pub struct MonitorModule {
    control: ReliableControlBus,
    clock: Arc<dyn TimeSource>,
    pending: BTreeMap<Uuid, Expectation>,
    outbox: VecDeque<ControlEvent>,
}

impl MonitorModule {
    pub fn new(control: ReliableControlBus, clock: Arc<dyn TimeSource>) -> Self {
        Self {
            control,
            clock,
            pending: BTreeMap::new(),
            outbox: VecDeque::new(),
        }
    }

    fn handle(&mut self, event: &ControlEvent) {
        match event {
            ControlEvent::ConsciousBroadcast(wave) => {
                let label = wave
                    .trigger_tail
                    .iter()
                    .fold(wave.effective_label.clone(), |label, turn| {
                        label.combine(&turn.label)
                    });
                for action in &wave.actions {
                    self.pending
                        .entry(action.task_id)
                        .or_insert_with(|| Expectation {
                            wave_id: wave.wave_id,
                            cap: wave.arena_cap.clone(),
                            label: label.clone(),
                            trigger_seq: wave.trigger_seq,
                            started: false,
                            consumed: 0,
                            speech: action.action_id.as_ref() == SPEECH_ACTION,
                            tool: action.action_id.as_ref().starts_with(TOOL_PREFIX),
                        });
                }
            }
            ControlEvent::TaskLifecycle(TaskLifecycle::Started { task_id }) => {
                if let Some(expected) = self.pending.get_mut(task_id) {
                    expected.started = true;
                } else {
                    tracing::error!(%task_id, "started action has no signed expectation");
                }
            }
            ControlEvent::Consumed {
                task_id,
                index,
                text,
            } => {
                if let Some(entry) = self.pending.get_mut(task_id).filter(|e| {
                    e.started
                        && e.speech
                        && e.consumed == *index
                        && e.label.can_flow_to(e.cap.clearance())
                        && !text.is_empty()
                        && text.len() <= 16384
                }) {
                    entry.consumed += 1;
                    self.outbox.push_back(ControlEvent::PrefixVerified {
                        task_id: *task_id,
                        arena: entry.cap.key().clone(),
                        label: entry.label.clone(),
                        trigger_seq: entry.trigger_seq,
                        index: *index,
                        text: text.clone(),
                    });
                }
            }
            ControlEvent::TaskLifecycle(TaskLifecycle::Finished { task_id, report }) => {
                self.verify(*task_id, Some(report), false)
            }
            ControlEvent::TaskLifecycle(TaskLifecycle::Cancelled { task_id }) => {
                self.verify(*task_id, None, true)
            }
            ControlEvent::TaskLifecycle(TaskLifecycle::Failed { task_id, reason }) => {
                tracing::debug!(%task_id, %reason, "action ended with a failure");
                self.verify(*task_id, None, false);
            }
            _ => {}
        }
    }

    fn verify(&mut self, task_id: Uuid, report: Option<&ActionExecutionReport>, cancelled: bool) {
        let Some(expected) = self.pending.remove(&task_id).filter(|entry| entry.started) else {
            return;
        };
        let mut label = expected.label;
        if let Some(output) = report.and_then(|report| report.tool_output.as_ref()) {
            label = label.combine(&output.label);
        }
        let flow_allowed = label.can_flow_to(expected.cap.clearance());
        let report = report.filter(|_| flow_allowed);
        let succeeded = report.is_some_and(|report| {
            let speech_ok = match &report.delivery {
                Some(delivery) => !delivery.interrupted && !delivery.delivered_segments.is_empty(),
                None => !expected.speech,
            };
            speech_ok && (!expected.tool || report.tool_output.is_some())
        });
        let delivery = report.and_then(|report| report.delivery.as_ref());
        let delivered = delivery
            .into_iter()
            .flat_map(|receipt| receipt.delivered_segments.iter())
            .flat_map(|segment| segment.text.chars());
        let preview: String = delivered.clone().take(160).collect();
        let summary_preview = if !preview.is_empty() {
            Some(preview)
        } else {
            report
                .filter(|_| succeeded)
                .and_then(|report| report.summary.as_ref())
                .map(|summary| summary.chars().take(160).collect())
        };
        self.control
            .telemetry()
            .publish(TelemetryEvent::OutcomeVerified {
                wave_id: expected.wave_id,
                task_id,
                arena_key: expected.cap.key().clone(),
                succeeded,
                interrupted: delivery.is_some_and(|receipt| receipt.interrupted),
                delivered_chars: delivered.count(),
                summary_preview,
                confidentiality: label.confidentiality.join(expected.cap.clearance()),
            });
        self.outbox
            .push_back(ControlEvent::OutcomeVerified(VerifiedOutcome {
                cancelled,
                task_id,
                arena_key: expected.cap.key().clone(),
                trigger_seq: expected.trigger_seq,
                label,
                succeeded,
                report: report.cloned(),
                mono_ts: self.clock.mono_now(),
                unix_ts: self.clock.unix_now(),
            }));
    }

    /// Keep the monitor active until the coordinator has published all terminal events.
    pub async fn run(
        mut self,
        mailbox: Arc<SubscriberMailbox>,
        shutdown: CancellationToken,
    ) -> Result<(), PcsError> {
        let mut stopping = false;
        loop {
            flush_events(&self.control, &mut self.outbox)?;
            if stopping {
                if let Some(event) = mailbox.try_recv() {
                    self.handle(&event);
                    continue;
                }
                if self.outbox.is_empty() {
                    return Ok(());
                }
            }
            tokio::select! {
                biased;
                () = shutdown.cancelled(), if !stopping => stopping = true,
                event = mailbox.recv(), if !stopping => match event {
                    Some(event) => self.handle(&event),
                    None => stopping = true,
                },
                () = tokio::time::sleep(BUS_RETRY), if !self.outbox.is_empty() => {},
            }
        }
    }
}
