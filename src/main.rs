use std::sync::Arc;

use anyhow::Context;
use mcp_inference_router::config::RouterConfig;
use mcp_inference_router::console;
use mcp_inference_router::router::Router;
use mcp_inference_router::server::InferenceRouterServer;
use mcp_inference_router::telemetry::{self, Telemetry};
use rmcp::ServiceExt;
use rmcp::transport::stdio;

/// Config path: `--config <path>`, else `$ROUTER_CONFIG`, else `router.toml`.
fn config_path() -> String {
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        if a == "--config" {
            if let Some(p) = args.next() {
                return p;
            }
        } else if let Some(p) = a.strip_prefix("--config=") {
            return p.to_string();
        }
    }
    std::env::var("ROUTER_CONFIG").unwrap_or_else(|_| "router.toml".into())
}

/// `--console`: serve only the web console (no MCP stdio), for demos.
fn console_only() -> bool {
    std::env::args().any(|a| a == "--console")
}

#[tokio::main]
async fn main() {
    telemetry::init_tracing();
    let code = match run().await {
        Ok(()) => 0,
        Err(e) => {
            tracing::error!(error = format!("{e:#}"), "exiting");
            1
        }
    };
    // Exit explicitly: dropping the runtime would wait on blocking stdin
    // reads and SQLite worker threads that never finish on their own.
    std::process::exit(code);
}

async fn run() -> anyhow::Result<()> {
    let path = config_path();
    let cfg = RouterConfig::load(&path)?;
    tracing::info!(config = %path, db = %cfg.server.db_path, "starting mcp-inference-router");

    let telemetry = Arc::new(Telemetry::new());
    let addr = cfg.server.metrics_addr.clone();
    let router = Arc::new(
        Router::from_config(cfg, telemetry.clone())
            .await
            .context("initialising router")?,
    );

    if console_only() {
        anyhow::ensure!(!addr.is_empty(), "--console needs server.metrics_addr");
        tracing::info!("console-only mode: open http://{addr}/");
        tokio::select! {
            r = console::serve(&addr, router.clone(), telemetry) => r?,
            _ = tokio::signal::ctrl_c() => {}
        }
        router.flush().await;
        return Ok(());
    }

    if !addr.is_empty() {
        let (r, t) = (router.clone(), telemetry);
        tokio::spawn(async move {
            // Several MCP clients may each start a copy of this server; only
            // the first gets the port, and the rest keep running without it.
            if let Err(e) = console::serve(&addr, r, t).await {
                tracing::warn!(%addr, error = %e, "console and metrics endpoint disabled");
            }
        });
    }
    let service = InferenceRouterServer::new(router.clone())
        .serve(stdio())
        .await
        .context("starting MCP stdio transport")?;
    service.waiting().await?;
    router.flush().await;
    Ok(())
}
