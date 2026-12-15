//! llm-affinity-router — session-aware HTTP router for on-prem LLM backends.
//!
//! Thin CLI wrapper around [`router`]: parse flags/config, init logging, spin up the
//! multi-threaded async runtime, and hand control to [`router::run`].

mod router;

use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;

/// Session-aware HTTP router in front of multiple LLM backends: pins each agent session
/// (session-identifier header, or body session_id) to one backend for KV/checkpoint affinity and
/// spreads NEW sessions across backends by load. Failover re-pins to a healthy backend.
#[derive(Parser)]
#[command(name = "llm-affinity-router", version, about)]
struct Cli {
    /// Backend as `name=url` (or bare `url`); repeatable. Overrides [[backend]] from --config.
    #[arg(long = "backend")]
    backends: Vec<String>,

    /// Local interface to bind: 0.0.0.0 (all interfaces) or 127.0.0.1 (loopback). Overrides [router] bind_addr from --config.
    #[arg(long)]
    bind_addr: Option<String>,

    /// Local port to serve on. Overrides [router] bind_port from --config.
    #[arg(long)]
    bind_port: Option<u16>,

    /// TOML config file providing backends/bind values; CLI flags override it.
    #[arg(long)]
    config: Option<PathBuf>,
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let settings = router::RouterSettings::resolve(
        cli.backends,
        cli.bind_addr,
        cli.bind_port,
        cli.config.as_deref(),
    )?;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    log::info!("Starting session-aware router");
    rt.block_on(router::run(&settings))?;
    Ok(())
}
