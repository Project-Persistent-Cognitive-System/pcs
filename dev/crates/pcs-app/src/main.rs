#![forbid(unsafe_code)]

mod clock_plugin;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    pcs_app::run(vec![std::sync::Arc::new(clock_plugin::ClockPlugin)]).await
}
