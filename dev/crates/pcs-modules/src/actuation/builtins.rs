//! Built-in capabilities operate through their leased facades.

use std::sync::{Mutex, PoisonError};

use pcs_core::{
    action_ctx::ActionContext,
    bus::PerceptRouter,
    clock::TimeSource,
    error::PcsError,
    future::BoxFuture,
    ports::CapabilityPlugin,
    schema::{
        ActionDescriptor, ActionEnvelope, ActionExecutionReport, ArenaTrackView, DeliveryReceipt,
        ModelTaskRole, Percept, PerceptOriginClass, QoSClass, ToolDescriptor,
    },
    security::{ArenaCap, IntegrityLevel, SecurityLabel},
};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::{cortices::ReviewRequest, executive::INTROSPECTION_ACTION};

pub(crate) const SPEECH_ACTION: &str = "speak";
pub(crate) const TOOL_PREFIX: &str = "tool/";

fn instruction<'a>(args: &'a Value, default: &'a str) -> &'a str {
    args.get("instruction")
        .and_then(Value::as_str)
        .or_else(|| args.as_str())
        .unwrap_or(default)
}

#[derive(Default)]
pub struct SpeechCapability;

impl SpeechCapability {
    pub(super) async fn deliver(
        &self,
        envelope: ActionEnvelope,
        ctx: ActionContext,
        progress: &Mutex<DeliveryReceipt>,
        delivered: impl Fn(usize, &str) + Send,
    ) -> Result<ActionExecutionReport, PcsError> {
        let mut stream = ctx
            .cortices()
            .speak(
                instruction(&envelope.args, "Respond to the current message."),
                QoSClass::Realtime,
            )
            .await?;
        let cancel = ctx.cancellation_token();
        let mut last_key: Option<String> = None;
        loop {
            if cancel.is_cancelled() {
                return Ok(speech_report(progress, true, None));
            }
            let segment = match stream.next().await {
                Ok(Some(segment)) => segment,
                Ok(None) => return Ok(speech_report(progress, cancel.is_cancelled(), None)),
                Err(error) => return Ok(speech_report(progress, true, Some(error.to_string()))),
            };
            let key = segment
                .text
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            if key.is_empty() || last_key.as_ref() == Some(&key) {
                continue;
            }
            match ctx.effector().deliver_segment(segment.clone()).await {
                Ok(ack) if ack.delivered => {
                    let mut receipt = progress.lock().unwrap_or_else(PoisonError::into_inner);
                    let index = receipt.delivered_segments.len();
                    delivered(index, &segment.text);
                    receipt.delivered_segments.push(segment);
                    last_key = Some(key);
                }
                Ok(_) => return Ok(speech_report(progress, true, None)),
                Err(error) => return Ok(speech_report(progress, true, Some(error.to_string()))),
            }
        }
    }
}

pub(super) fn speech_report(
    progress: &Mutex<DeliveryReceipt>,
    interrupted: bool,
    summary: Option<String>,
) -> ActionExecutionReport {
    let mut delivery = progress
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    delivery.interrupted = interrupted;
    ActionExecutionReport {
        delivery: Some(delivery),
        tool_output: None,
        summary,
    }
}

impl CapabilityPlugin for SpeechCapability {
    fn plugin_id(&self) -> &str {
        SPEECH_ACTION
    }

    fn available_actions(&self, arenas: &[ArenaTrackView]) -> Vec<ActionDescriptor> {
        let track = arenas
            .iter()
            .flat_map(|arena| arena.tracks.iter())
            .find(|track| track.as_ref() == "speech");
        track.into_iter().map(|track| ActionDescriptor {
            action_id: SPEECH_ACTION.into(),
            description: "Speak to the current arena".into(),
            parameters_schema: json!({"type":"object","properties":{"instruction":{"type":"string"}}}),
            min_integrity: IntegrityLevel::UntrustedExternal,
            track_id: Some(track.clone()),
        }).collect()
    }

    fn execute(
        &self,
        envelope: ActionEnvelope,
        ctx: ActionContext,
    ) -> BoxFuture<'_, Result<ActionExecutionReport, PcsError>> {
        Box::pin(async move {
            self.deliver(
                envelope,
                ctx,
                &Mutex::new(DeliveryReceipt::default()),
                |_, _| {},
            )
            .await
        })
    }
}

pub struct ToolInvokeCapability {
    tool: ToolDescriptor,
    action: String,
}

impl ToolInvokeCapability {
    pub fn new(tool: ToolDescriptor) -> Self {
        let action = format!("{TOOL_PREFIX}{}", tool.tool_id);
        Self { tool, action }
    }
}

impl CapabilityPlugin for ToolInvokeCapability {
    fn method(&self) -> Option<pcs_core::practice::Method> {
        Some(pcs_core::practice::Method {
            identity: self.action.as_str().into(),
            equivalent: None,
        })
    }

    fn plugin_id(&self) -> &str {
        &self.action
    }

    fn available_actions(&self, arenas: &[ArenaTrackView]) -> Vec<ActionDescriptor> {
        if arenas.is_empty() {
            return Vec::new();
        }
        vec![ActionDescriptor {
            action_id: self.action.as_str().into(),
            description: self.tool.description.clone(),
            parameters_schema: self.tool.parameters_schema.clone(),
            min_integrity: self.tool.min_integrity,
            track_id: None,
        }]
    }

    fn execute(
        &self,
        envelope: ActionEnvelope,
        ctx: ActionContext,
    ) -> BoxFuture<'_, Result<ActionExecutionReport, PcsError>> {
        Box::pin(async move {
            let args = if envelope.args.is_null() || envelope.args.is_string() {
                let prompt = format!(
                    "Prepare arguments for {}. {}",
                    self.tool.tool_id,
                    instruction(&envelope.args, &self.tool.description)
                );
                ctx.cortices()
                    .plan(&prompt, &self.tool.parameters_schema, QoSClass::Background)
                    .await?
            } else {
                envelope.args
            };
            let output = ctx.tools().invoke(&self.tool.tool_id, args).await?;
            Ok(ActionExecutionReport {
                delivery: None,
                tool_output: Some(output),
                summary: None,
            })
        })
    }
}

#[derive(Default)]
pub struct IntrospectionCapability;

impl IntrospectionCapability {
    pub(super) fn publish_review(
        id: Uuid,
        router: &PerceptRouter,
        cap: &ArenaCap,
        label: &SecurityLabel,
        summary: &str,
        clock: &dyn TimeSource,
    ) -> Result<(), PcsError> {
        router.route(
            cap,
            Percept {
                attachments: Vec::new(),
                percept_id: id,
                sender_anchor: None,
                origin_class: PerceptOriginClass::InternalIntrospection,
                label: label.clone(),
                content: summary.into(),
                mono_ts: clock.mono_now(),
                unix_ts: clock.unix_now(),
            },
        )?;
        Ok(())
    }
}

impl CapabilityPlugin for IntrospectionCapability {
    fn plugin_id(&self) -> &str {
        INTROSPECTION_ACTION
    }

    fn available_actions(&self, arenas: &[ArenaTrackView]) -> Vec<ActionDescriptor> {
        if arenas.is_empty() {
            return Vec::new();
        }
        vec![ActionDescriptor {
            action_id: INTROSPECTION_ACTION.into(),
            description: "Recall and privately review an unfinished thought".into(),
            parameters_schema: json!({"type":"object","properties":{"instruction":{"type":"string"},"query":{"type":"string"}}}),
            min_integrity: IntegrityLevel::UntrustedExternal,
            track_id: None,
        }]
    }

    fn execute(
        &self,
        envelope: ActionEnvelope,
        ctx: ActionContext,
    ) -> BoxFuture<'_, Result<ActionExecutionReport, PcsError>> {
        Box::pin(async move {
            let schema = json!({"type":"object","required":["reflection"],"properties":{"reflection":{"type":"string","maxLength":1200}}});
            let directive = instruction(&envelope.args, "核对先前的承诺与未竟之事。");
            let query = envelope
                .args
                .get("query")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|q| !q.is_empty());
            let prompt = serde_json::to_string(&ReviewRequest {
                query: query.map(str::to_owned),
                instruction: directive.to_owned(),
            })
            .map_err(|error| PcsError::Inference {
                message: format!("invalid review request: {error}"),
                retriable: false,
            })?;
            let plan = ctx
                .cortices()
                .plan_for(
                    ModelTaskRole::IntrospectionReviewer,
                    &prompt,
                    &schema,
                    QoSClass::Background,
                )
                .await?;
            let reflection = plan
                .get("reflection")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|text| !text.is_empty())
                .ok_or_else(|| PcsError::Inference {
                    message: "missing reflection".into(),
                    retriable: false,
                })?;
            Ok(ActionExecutionReport {
                delivery: None,
                tool_output: None,
                summary: Some(reflection.chars().take(1200).collect()),
            })
        })
    }
}
