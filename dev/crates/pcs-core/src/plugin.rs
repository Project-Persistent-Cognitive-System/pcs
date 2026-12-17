//! Versioned source API for trusted, statically linked extensions.
//! No registry, arena credentials, database handles or model clients cross this boundary.

use serde_json::Value;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

use crate::{
    clock::TimeSource,
    error::PcsError,
    future::BoxFuture,
    ports::{CapabilityPlugin, ToolHandler},
    schema::{MediaUpload, TrackId},
    security::ArenaKey,
};

pub const PLUGIN_API_VERSION: u32 = 1;
pub const MAX_SNAPSHOT_BYTES: usize = 256 * 1024;

pub fn valid_plugin_id(id: &str) -> bool {
    id.len() <= 64
        && id.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && id.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-' | b'.')
        })
        && !id.ends_with('.')
        && !id.contains("..")
}

#[derive(Debug, Clone, PartialEq)]
pub struct PluginSnapshot {
    pub revision: u64,
    pub value: Option<Value>,
}

/// A private snapshot for this plugin and instance. Clearing preserves the revision.
pub trait PluginStorage: Send + Sync + 'static {
    fn load(&self) -> BoxFuture<'_, Result<PluginSnapshot, PcsError>>;
    fn compare_exchange(
        &self,
        expected: u64,
        value: Option<Value>,
    ) -> BoxFuture<'_, Result<PluginSnapshot, PcsError>>;
}

#[derive(Debug, Clone, Copy)]
pub struct PluginManifest {
    pub id: &'static str,
    pub version: &'static str,
    pub api_version: u32,
    /// Positive schema revision. None requests no disk access from the host.
    pub state_schema: Option<u32>,
}

pub struct PluginContext {
    /// Named inputs granted by this instance. These are names, never credentials.
    pub inputs: Vec<ArenaKey>,
    pub clock: Arc<dyn TimeSource>,
    pub storage: Option<Arc<dyn PluginStorage>>,
    pub offline: bool,
}

/// Only submit meaningful observations. High-rate sampling stays local to the plugin.
/// The host stamps time, clearance, origin and untrusted integrity.
pub trait PluginIngress: Send + Sync + 'static {
    fn submit(
        &self,
        arena: ArenaKey,
        content: String,
        attachments: Vec<MediaUpload>,
    ) -> BoxFuture<'_, Result<u64, PcsError>>;
}

pub trait PluginSensor: Send + Sync + 'static {
    /// Runs until shutdown. Unexpected exit fails the host just like other ingress workers.
    fn run(
        &self,
        ingress: Arc<dyn PluginIngress>,
        shutdown: CancellationToken,
    ) -> BoxFuture<'_, Result<(), PcsError>>;
}

#[derive(Default)]
pub struct PluginExports {
    pub sensor: Option<Arc<dyn PluginSensor>>,
    pub tools: Vec<Arc<dyn ToolHandler>>,
    pub capabilities: Vec<Arc<dyn CapabilityPlugin>>,
    pub tracks: Vec<TrackId>,
}

pub trait Plugin: Send + Sync + 'static {
    /// Pure and stable, also callable during read-only inspection.
    fn manifest(&self) -> PluginManifest;
    fn start(&self, context: PluginContext) -> BoxFuture<'_, Result<PluginExports, PcsError>>;
    /// Must tolerate partial startup. The storage handle is revoked after this returns.
    fn stop(&self) -> BoxFuture<'_, Result<(), PcsError>> {
        Box::pin(async { Ok(()) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_bounded_and_unambiguous() {
        assert!(valid_plugin_id("viz.camera_1-a"));
        assert!(valid_plugin_id(&"a".repeat(64)));
        for bad in [
            "",
            "A",
            "a.",
            "a..b",
            "a/b",
            "a:b",
            "0",
            "词",
            &"a".repeat(65),
        ] {
            assert!(!valid_plugin_id(bad));
        }
    }
}
