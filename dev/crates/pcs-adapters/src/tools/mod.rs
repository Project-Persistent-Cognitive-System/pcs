//! Register the local tools through the shared tool port.

pub mod info_feed;
pub mod notebook;

use std::{collections::BTreeMap, sync::Arc};

use pcs_core::ports::ToolHandler;

use self::{info_feed::InfoFeedTool, notebook::NotebookTool};

pub fn register_default_tools(
    notebook: Arc<NotebookTool>,
) -> Arc<BTreeMap<String, Arc<dyn ToolHandler>>> {
    let tools: [Arc<dyn ToolHandler>; 2] = [notebook, Arc::new(InfoFeedTool)];
    Arc::new(
        tools
            .into_iter()
            .map(|tool| (tool.descriptor().tool_id, tool))
            .collect(),
    )
}

fn arguments_schema<T: schemars::JsonSchema>() -> serde_json::Value {
    // A RootSchema generated from these typed arguments is always JSON-compatible.
    serde_json::to_value(schemars::schema_for!(T)).unwrap_or(serde_json::Value::Null)
}
