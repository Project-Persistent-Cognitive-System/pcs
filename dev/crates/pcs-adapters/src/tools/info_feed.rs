//! Deterministic simulated external feed content.

use pcs_core::{
    error::PcsError,
    future::BoxFuture,
    ports::{ToolCallScope, ToolHandler},
    schema::{ToolDescriptor, ToolOutput},
    security::{IntegrityLevel, SecurityLabel},
};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Default, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
struct FeedArgs {
    topic: Option<String>,
}

#[derive(Default)]
pub struct InfoFeedTool;

impl ToolHandler for InfoFeedTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            tool_id: "info_feed".into(),
            description: "Read a short simulated external information feed.".into(),
            parameters_schema: super::arguments_schema::<FeedArgs>(),
            min_integrity: IntegrityLevel::UntrustedExternal,
        }
    }

    fn invoke(
        &self,
        args: Value,
        scope: ToolCallScope,
    ) -> BoxFuture<'_, Result<ToolOutput, PcsError>> {
        Box::pin(async move {
            if scope.cancel_token.is_cancelled() {
                return Err(PcsError::Cancelled("feed read cancelled".into()));
            }
            let args: FeedArgs = if args.is_null() {
                FeedArgs::default()
            } else {
                serde_json::from_value(args).map_err(|error| PcsError::Tool {
                    tool_id: "info_feed".into(),
                    reason: error.to_string(),
                })?
            };
            let topic = args.topic.as_deref().unwrap_or("general");
            Ok(ToolOutput {
                content: json!({"topic": topic, "items": ["A community library is hosting a weekend reading group.", "A local observatory shared a guide to the evening sky."]}),
                label: SecurityLabel {
                    integrity: IntegrityLevel::UntrustedExternal,
                    confidentiality: scope.caller_label.confidentiality,
                },
            })
        })
    }
}
