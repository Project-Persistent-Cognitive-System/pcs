//! Optional local clock. This consumer only depends on the public plugin API.
use pcs_core::{
    clock::{MonoMs, TimeSource},
    error::PcsError,
    future::BoxFuture,
    plugin::{Plugin, PluginContext, PluginExports, PluginManifest, PLUGIN_API_VERSION},
    ports::{ToolCallScope, ToolHandler},
    schema::{ToolDescriptor, ToolOutput},
    security::IntegrityLevel,
};
use serde_json::{json, Value};
use std::sync::Arc;

pub struct ClockPlugin;

impl Plugin for ClockPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: "clock",
            version: env!("CARGO_PKG_VERSION"),
            api_version: PLUGIN_API_VERSION,
            state_schema: Some(1),
        }
    }

    fn start(&self, context: PluginContext) -> BoxFuture<'_, Result<PluginExports, PcsError>> {
        Box::pin(async move {
            let storage = context
                .storage
                .ok_or_else(|| PcsError::Config("clock needs storage".into()))?;
            let previous = storage.load().await?;
            let count = match previous.value {
                None => Some(0),
                Some(value) => value.as_u64(),
            }
            .and_then(|n| n.checked_add(1))
            .ok_or_else(|| PcsError::Storage("invalid clock state".into()))?;
            storage
                .compare_exchange(previous.revision, Some(json!(count)))
                .await?;
            let tool = ClockTool {
                start: context.clock.mono_now(),
                clock: context.clock,
                count,
            };
            Ok(PluginExports {
                tools: vec![Arc::new(tool)],
                ..Default::default()
            })
        })
    }
}

struct ClockTool {
    start: MonoMs,
    clock: Arc<dyn TimeSource>,
    count: u64,
}

impl ToolHandler for ClockTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            tool_id: "clock".into(),
            description: "Read UTC Unix milliseconds, plugin uptime in ms and start count.".into(),
            parameters_schema: json!({"type":"object","properties":{},"additionalProperties":false}),
            min_integrity: IntegrityLevel::PrincipalVerified,
        }
    }

    fn invoke(
        &self,
        args: Value,
        scope: ToolCallScope,
    ) -> BoxFuture<'_, Result<ToolOutput, PcsError>> {
        Box::pin(async move {
            if scope.cancel_token.is_cancelled() {
                return Err(PcsError::Cancelled("clock cancelled".into()));
            }
            if scope.caller_label.integrity != IntegrityLevel::PrincipalVerified
                || args != json!({})
            {
                return Err(PcsError::Tool {
                    tool_id: "clock".into(),
                    reason: "requires a verified caller and empty arguments".into(),
                });
            }
            Ok(ToolOutput {
                content: json!({"unix_ms":self.clock.unix_now().0, "uptime_ms":self.clock.mono_now().elapsed_since(self.start),"starts":self.count}),
                label: scope.caller_label,
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pcs_adapters::plugin_store::PluginStore;
    use pcs_core::{
        clock::TokioWallClock,
        security::{ConfidentialityScope, SecurityLabel},
    };
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn clock_reads_verified_scope_and_persists_per_instance(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        for n in 1..=2 {
            let cancel = CancellationToken::new();
            let store = Arc::new(
                PluginStore::open(&dir.path().join("test.db"), "clock", 1, cancel.clone()).await?,
            );
            let exports = ClockPlugin
                .start(PluginContext {
                    clock: Arc::new(TokioWallClock::new()),
                    offline: true,
                    storage: Some(store.clone()),
                    inputs: vec![],
                })
                .await?;
            let tool = &exports.tools[0];
            assert_eq!(tool.descriptor().tool_id, "clock");
            let mut scope = ToolCallScope {
                arena_key: "private".into(),
                caller_label: SecurityLabel {
                    integrity: IntegrityLevel::PrincipalVerified,
                    confidentiality: ConfidentialityScope::PrincipalPrivate,
                },
                target_clearance: ConfidentialityScope::PrincipalPrivate,
                cancel_token: CancellationToken::new(),
            };
            let output = tool.invoke(json!({}), scope.clone()).await?;
            assert_eq!(output.content["starts"], n);
            assert_eq!(output.label, scope.caller_label);
            scope.caller_label.integrity = IntegrityLevel::TrustedPeer;
            assert!(tool.invoke(json!({}), scope).await.is_err());
            cancel.cancel();
            store.drain().await?;
        }
        Ok(())
    }
}
