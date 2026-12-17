//! Application entry point for binaries which link their own trusted plugins.
#![forbid(unsafe_code)]

mod extensions;
mod plugins;
mod wiring;

use pcs_core::plugin::Plugin;
use std::sync::Arc;

use std::path::PathBuf;

use clap::{Parser, Subcommand};
use pcs_adapters::control_plane::LocalAuth;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(version, about = "Personal Cognitive System")]
struct Args {
    /// Configuration directory or its runtime.toml file.
    #[arg(long, global = true, default_value = "dev/config", value_name = "PATH")]
    config: PathBuf,

    /// Validate the configuration, persona and seed data, then exit.
    #[arg(long)]
    check_only: bool,

    /// Use local deterministic drivers even when model credentials are available.
    #[arg(long)]
    offline: bool,

    /// Use only the configured token environment variable for control authentication.
    #[arg(long)]
    no_persist_control_token: bool,

    /// Open a credential-free control port for an isolated temporary instance.
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..), conflicts_with = "check_only")]
    local_debug_control: Option<u16>,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// List compiled-in plugins without opening an instance.
    Plugins,
    /// Manage local WebUI authentication for the selected instance.
    Auth {
        #[command(subcommand)]
        operation: AuthOperation,
    },
}

#[derive(Subcommand)]
enum AuthOperation {
    /// Issue a short-lived one-time pairing code for the unbound instance.
    Pair,
    /// Replace legacy token authentication with TOTP. Stop PCS first.
    Migrate,
    /// Clear the authenticator binding and pending pairing. Stop PCS first.
    Reset,
}

/// Parse the standard PCS arguments and supervise one instance until exit.
/// Static plugins and supervised processes have independent opt-in registries.
pub async fn run(extensions: Vec<Arc<dyn Plugin>>) -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    if matches!(args.command, Some(Command::Plugins)) {
        return Ok(plugins::list(extensions)?);
    }
    if let Some(Command::Auth { operation }) = args.command {
        let code = tokio::task::spawn_blocking(move || {
            let directory = std::fs::canonicalize(wiring::config_directory(&args.config))?;
            if !std::fs::symlink_metadata(directory.join("runtime.toml"))?.is_file() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "expected an existing instance runtime.toml",
                ));
            }
            let auth = LocalAuth::open(&directory)?;
            match operation {
                AuthOperation::Pair => auth.issue_pairing_code().map(Some),
                AuthOperation::Migrate => auth.migrate().map(|()| None),
                AuthOperation::Reset => auth.reset().map(|()| None),
            }
        })
        .await??;
        if let Some(code) = code {
            println!("{code}");
        }
        return Ok(());
    }
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .try_init()
        .map_err(|error| std::io::Error::other(error.to_string()))?;
    let mut project = if args.check_only {
        wiring::ProjectConfig::load(&args.config).await?
    } else {
        wiring::ProjectConfig::load_or_initialize(&args.config).await?
    };
    project.plugins = plugins::Plan::read(&project.directory, extensions).await?;
    if args.check_only {
        extensions::preflight(project.directory.clone()).await?;
        tracing::info!(persona = %project.snapshot.persona.persona_id, "configuration is valid");
        return Ok(());
    }
    let (mut app, _control_lock) = wiring::wire_and_spawn_all(
        project,
        args.offline,
        !args.no_persist_control_token,
        args.local_debug_control,
    )
    .await?;
    tracing::info!("Enter a message or type :help. Use :quit or Ctrl-C to stop.");
    let signal = tokio::select! {
        signal = tokio::signal::ctrl_c() => signal,
        service = app.next_exit() => {
            if let Some(service) = service { tracing::info!(service, "application service exited"); }
            Ok(())
        },
    };
    let drained = app.shutdown().await;
    signal?;
    drained?;
    Ok(())
}
