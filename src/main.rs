use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use tracing::{error, info};

use flop_mpp_gateway::config::GatewayConfig;
use flop_mpp_gateway::http::{build_router, AppState};
use flop_mpp_gateway::ledger::PaymentLedger;
use flop_mpp_gateway::tempo::{HttpTempoRpc, TempoRpc};
use flop_mpp_gateway::upstream::FlopHttpUpstream;

#[derive(Debug, Parser)]
#[command(name = "flop-mpp-gateway", about = "Tempo MPP gateway for FLOP Network inference")]
struct Cli {
    #[arg(short, long, env = "FLOP_MPP_CONFIG", default_value = "config.toml")]
    config: PathBuf,
    #[arg(long, help = "Skip startup Tempo eth_chainId check")]
    skip_startup_rpc_check: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "flop_mpp_gateway=info".into()),
        )
        .init();

    let cli = Cli::parse();
    let config = GatewayConfig::from_file(&cli.config)?;
    let ledger = PaymentLedger::open(&config.server.sqlite_path)?;
    let recovered = ledger.recover_abandoned_executing(
        config.server.max_retry_credits,
        config.server.retry_credit_ttl_secs,
        chrono::Utc::now().timestamp(),
    )?;
    if recovered.pre_dispatch_credited > 0 || recovered.ambiguous_marked_unknown > 0 {
        info!(
            pre_dispatch_credited = recovered.pre_dispatch_credited,
            ambiguous_marked_unknown = recovered.ambiguous_marked_unknown,
            "recovered abandoned in-flight payments on startup"
        );
    }
    let tempo_rpc = Arc::new(HttpTempoRpc::new(
        config.tempo.rpc_url.clone(),
        Duration::from_secs(config.tempo.rpc_timeout_secs),
        Duration::from_secs(config.tempo.receipt_poll_timeout_secs),
    )?);

    if !cli.skip_startup_rpc_check {
        let actual_chain_id = tempo_rpc.chain_id().await?;
        if actual_chain_id != config.tempo.chain_id {
            error!(
                expected = config.tempo.chain_id,
                actual = actual_chain_id,
                "Tempo RPC chain_id mismatch"
            );
            return Err(format!(
                "Tempo RPC chain_id mismatch: expected {}, got {actual_chain_id}",
                config.tempo.chain_id
            )
            .into());
        }
    }

    let upstream = Arc::new(FlopHttpUpstream::new(&config.upstream)?);
    let bind = config.server.bind;
    let state = Arc::new(AppState {
        config,
        ledger,
        tempo_rpc,
        upstream,
    });

    let app = build_router(state);
    let listener = tokio::net::TcpListener::bind(bind).await?;
    info!(%bind, "flop-mpp-gateway listening");
    axum::serve(listener, app).await?;
    Ok(())
}
