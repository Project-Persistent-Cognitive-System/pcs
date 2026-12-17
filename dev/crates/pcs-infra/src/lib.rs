//! Infrastructure ports, multi-protocol routing, presets, QoS and telemetry.

pub mod billing;
pub mod config_watcher;
pub mod jev_driver;
pub mod media;
pub mod mock_drivers;
pub mod model_catalog;
pub mod model_router;
pub mod presets;
pub mod protocols;
pub mod qos_limiter;
pub mod telemetry;

pub use protocols::{
    discovery::{discover_provider_models, ModelDiscoveryOutcome},
    probe_provider_connectivity, ProviderProbeOutcome,
};

#[cfg(test)]
mod tests;
