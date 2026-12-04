//! Fires mixed requests at four mock backends and prints a results table.
//!
//! Run with `bench/run.sh` (or `cargo run --release --example bench`).
//! Options: `--requests N` (default 500), `--concurrency N` (default 25).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use futures::StreamExt;
use mcp_inference_router::backend::Backend;
use mcp_inference_router::backend::mock::MockBackend;
use mcp_inference_router::config::RouterConfig;
use mcp_inference_router::metrics::percentile;
use mcp_inference_router::router::{RouteError, RouteOutcome, RouteRequest, Router};
use mcp_inference_router::store::Store;
use mcp_inference_router::telemetry::Telemetry;

const CONFIG: &str = r#"
[server]
metrics_addr = ""
default_max_tokens = 256

[breaker]
failure_threshold = 5
open_ms = 2000
half_open_max_calls = 1
success_threshold = 2

[retry]
max_attempts = 2
base_delay_ms = 20
max_delay_ms = 200

[budget]
daily_usd = 0.05
on_exceeded = "downgrade"
downgrade_tiers = ["local"]

[cache]
enabled = true
ttl_secs = 600
max_entries = 1000

[policy]
code = ["premium", "standard"]
chat = ["standard", "economy", "local"]
summarize = ["economy", "local"]
default = ["standard", "economy", "local"]

[[backends]]
name = "premium"
kind = "mock"
model = "mock"
tier = "premium"
expected_latency_ms = 400
mock = { latency_ms = 0 }

[[backends]]
name = "standard"
kind = "mock"
model = "mock"
tier = "standard"
expected_latency_ms = 250
mock = { latency_ms = 0 }

[[backends]]
name = "economy"
kind = "mock"
model = "mock"
tier = "economy"
expected_latency_ms = 80
mock = { latency_ms = 0 }

[[backends]]
name = "local"
kind = "mock"
model = "mock"
tier = "local"
expected_latency_ms = 600
mock = { latency_ms = 0 }
"#;

fn arg(name: &str, default: usize) -> usize {
    let args: Vec<String> = std::env::args().collect();
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[derive(Default)]
struct PerBackend {
    served: u64,
    attempts: u64,
    errors: u64,
    cost: f64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let n = arg("--requests", 500);
    let concurrency = arg("--concurrency", 25);

    // Price/latency profiles loosely modelled on hosted vs local models.
    let premium = Arc::new(
        MockBackend::new("premium", "premium", 300, (3.0, 15.0))
            .with_jitter(200)
            .with_failure_rate(0.02),
    );
    let standard = Arc::new(
        MockBackend::new("standard", "standard", 150, (0.25, 2.0))
            .with_jitter(150)
            .with_failure_rate(0.05),
    );
    let economy = Arc::new(
        MockBackend::new("economy", "economy", 40, (0.59, 0.79))
            .with_jitter(60)
            .with_failure_rate(0.10),
    );
    let local = Arc::new(MockBackend::new("local", "local", 400, (0.0, 0.0)).with_jitter(400));
    // A hard outage on the main code-tier backend partway through the run.
    standard.set_outage(30, 90);

    let backends: Vec<Arc<dyn Backend>> = vec![premium, standard, economy, local];
    let router = Arc::new(
        Router::with_backends(
            RouterConfig::from_toml(CONFIG)?,
            backends,
            Store::open(":memory:").await?,
            Arc::new(Telemetry::new()),
        )
        .await?,
    );

    // Mixed workload: 30% code, 40% chat, 20% summarize, 10% untyped.
    // Roughly 15% of prompts repeat an earlier one (cache hits).
    let requests: Vec<RouteRequest> = (0..n)
        .map(|i| {
            let task = match i % 10 {
                0..=2 => Some("code"),
                3..=6 => Some("chat"),
                7..=8 => Some("summarize"),
                _ => None,
            };
            let id = if i % 7 == 6 { i % 40 } else { i };
            RouteRequest {
                prompt: format!("request {id}: {}", "lorem ipsum ".repeat(20 + id % 30)),
                task_type: task.map(str::to_string),
                ..Default::default()
            }
        })
        .collect();

    let started = Instant::now();
    let results: Vec<Result<RouteOutcome, RouteError>> = futures::stream::iter(requests)
        .map(|r| {
            let router = router.clone();
            async move { router.route(r).await }
        })
        .buffered(concurrency)
        .collect()
        .await;
    let wall = started.elapsed();

    let mut per: BTreeMap<String, PerBackend> = BTreeMap::new();
    let mut latencies = Vec::new();
    let (mut ok, mut failed, mut rejected, mut cached, mut downgraded, mut failovers) =
        (0u64, 0u64, 0u64, 0u64, 0u64, 0u64);
    let mut cost = 0.0;
    for r in &results {
        match r {
            Ok(o) => {
                ok += 1;
                latencies.push(o.latency_ms);
                cached += u64::from(o.cached);
                downgraded += u64::from(o.downgraded);
                failovers += u64::from(o.failovers);
                cost += o.cost_usd;
                if !o.cached {
                    let e = per.entry(o.backend.clone()).or_default();
                    e.served += 1;
                    e.cost += o.cost_usd;
                }
                for a in &o.attempts {
                    let e = per.entry(a.backend.clone()).or_default();
                    e.attempts += 1;
                    e.errors += u64::from(!a.ok);
                }
            }
            Err(RouteError::BudgetExceeded { .. }) => rejected += 1,
            Err(RouteError::AllFailed { attempts }) => {
                failed += 1;
                if std::env::var("BENCH_DEBUG").is_ok() {
                    eprintln!("failed: {}", r.as_ref().unwrap_err());
                }
                for a in attempts {
                    let e = per.entry(a.backend.clone()).or_default();
                    e.attempts += 1;
                    e.errors += 1;
                }
            }
            Err(_) => failed += 1,
        }
    }
    latencies.sort_by(f64::total_cmp);
    let p = |q| percentile(&latencies, q).unwrap_or(0.0);
    let metrics = router.get_metrics();

    println!("## Bench: {n} requests, concurrency {concurrency}\n");
    println!("| backend | served | attempts | errors | p50 ms | p95 ms | cost USD |");
    println!("|---|---:|---:|---:|---:|---:|---:|");
    for m in &metrics.backends {
        let e = per
            .get(&m.name)
            .map_or(PerBackend::default(), |e| PerBackend { ..*e });
        println!(
            "| {} | {} | {} | {} | {:.0} | {:.0} | {:.4} |",
            m.name,
            e.served,
            e.attempts,
            e.errors,
            m.window.p50_ms.unwrap_or(0.0),
            m.window.p95_ms.unwrap_or(0.0),
            e.cost
        );
    }
    println!();
    println!("| metric | value |");
    println!("|---|---:|");
    println!("| succeeded | {ok} / {n} |");
    println!("| failed (all backends down) | {failed} |");
    println!("| rejected by budget | {rejected} |");
    println!("| failovers | {failovers} |");
    println!("| cache hits | {cached} |");
    println!("| downgraded by budget | {downgraded} |");
    println!(
        "| route latency p50 / p95 / p99 | {:.0} / {:.0} / {:.0} ms |",
        p(50.0),
        p(95.0),
        p(99.0)
    );
    println!("| total cost | ${cost:.4} |");
    println!(
        "| wall time | {:.2} s ({:.0} req/s) |",
        wall.as_secs_f64(),
        n as f64 / wall.as_secs_f64()
    );
    Ok(())
}
