//! Prometheus metrics and tracing setup.

use std::sync::Arc;

use axum::Router as HttpRouter;
use axum::extract::State;
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::get;
use prometheus::{
    Counter, CounterVec, Gauge, GaugeVec, HistogramOpts, HistogramVec, IntCounter, IntCounterVec,
    Opts, Registry, TextEncoder,
};

use crate::breaker::CircuitState;

pub struct Telemetry {
    registry: Registry,
    requests: IntCounterVec,
    latency: HistogramVec,
    tokens: IntCounterVec,
    cost: CounterVec,
    breaker: GaugeVec,
    cache_hits: IntCounter,
    failovers: IntCounter,
    budget_events: IntCounterVec,
    repairs: IntCounterVec,
    spend_today: Gauge,
}

impl Telemetry {
    pub fn new() -> Self {
        let registry = Registry::new_custom(Some("mir".into()), None).expect("valid prefix");
        let requests = IntCounterVec::new(
            Opts::new("backend_requests_total", "Backend calls by outcome"),
            &["backend", "outcome"],
        )
        .unwrap();
        let latency = HistogramVec::new(
            HistogramOpts::new("backend_latency_seconds", "Backend call latency")
                .buckets(vec![0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0]),
            &["backend"],
        )
        .unwrap();
        let tokens = IntCounterVec::new(
            Opts::new("tokens_total", "Tokens processed"),
            &["backend", "direction"],
        )
        .unwrap();
        let cost =
            CounterVec::new(Opts::new("cost_usd_total", "Spend in USD"), &["backend"]).unwrap();
        let breaker = GaugeVec::new(
            Opts::new(
                "circuit_state",
                "Breaker state: 0 closed, 1 half-open, 2 open",
            ),
            &["backend"],
        )
        .unwrap();
        let cache_hits = IntCounter::new("cache_hits_total", "Prompt cache hits").unwrap();
        let failovers =
            IntCounter::new("failovers_total", "Backends abandoned mid-request").unwrap();
        let budget_events = IntCounterVec::new(
            Opts::new("budget_events_total", "Requests affected by the daily cap"),
            &["action"],
        )
        .unwrap();
        let repairs = IntCounterVec::new(
            Opts::new(
                "repairs_total",
                "Repair calls for invalid structured output",
            ),
            &["outcome"],
        )
        .unwrap();
        let spend_today = Gauge::new("spend_today_usd", "Spend so far today (UTC)").unwrap();

        for c in [
            Box::new(requests.clone()) as Box<dyn prometheus::core::Collector>,
            Box::new(latency.clone()),
            Box::new(tokens.clone()),
            Box::new(cost.clone()),
            Box::new(breaker.clone()),
            Box::new(cache_hits.clone()),
            Box::new(failovers.clone()),
            Box::new(budget_events.clone()),
            Box::new(repairs.clone()),
            Box::new(spend_today.clone()),
        ] {
            registry.register(c).expect("unique metric");
        }

        Self {
            registry,
            requests,
            latency,
            tokens,
            cost,
            breaker,
            cache_hits,
            failovers,
            budget_events,
            repairs,
            spend_today,
        }
    }

    pub fn observe(&self, backend: &str, latency_ms: f64, ok: bool, inp: u32, out: u32, cost: f64) {
        let outcome = if ok { "ok" } else { "error" };
        self.requests.with_label_values(&[backend, outcome]).inc();
        self.latency
            .with_label_values(&[backend])
            .observe(latency_ms / 1_000.0);
        self.tokens
            .with_label_values(&[backend, "input"])
            .inc_by(u64::from(inp));
        self.tokens
            .with_label_values(&[backend, "output"])
            .inc_by(u64::from(out));
        if cost > 0.0 {
            let c: Counter = self.cost.with_label_values(&[backend]);
            c.inc_by(cost);
        }
    }

    pub fn set_breaker(&self, backend: &str, state: CircuitState) {
        self.breaker
            .with_label_values(&[backend])
            .set(state.as_gauge());
    }

    pub fn cache_hit(&self) {
        self.cache_hits.inc();
    }

    pub fn failovers(&self, n: u32) {
        self.failovers.inc_by(u64::from(n));
    }

    pub fn budget_rejected(&self) {
        self.budget_events.with_label_values(&["rejected"]).inc();
    }

    pub fn budget_downgraded(&self) {
        self.budget_events.with_label_values(&["downgraded"]).inc();
    }

    pub fn repair(&self, fixed: bool) {
        self.repairs
            .with_label_values(&[if fixed { "fixed" } else { "failed" }])
            .inc();
    }

    pub fn set_spend_today(&self, usd: f64) {
        self.spend_today.set(usd);
    }

    pub fn render(&self) -> String {
        TextEncoder::new()
            .encode_to_string(&self.registry.gather())
            .unwrap_or_default()
    }

    /// Serves `GET /metrics` until the process exits.
    pub async fn serve(self: Arc<Self>, addr: &str) -> anyhow::Result<()> {
        let app = HttpRouter::new()
            .route("/metrics", get(metrics_handler))
            .with_state(self);
        let listener = tokio::net::TcpListener::bind(addr).await?;
        tracing::info!(addr = %listener.local_addr()?, "prometheus endpoint listening");
        axum::serve(listener, app).await?;
        Ok(())
    }
}

impl Default for Telemetry {
    fn default() -> Self {
        Self::new()
    }
}

async fn metrics_handler(State(t): State<Arc<Telemetry>>) -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        t.render(),
    )
}

/// Structured logs go to **stderr**: stdout carries the MCP JSON-RPC stream.
/// `LOG_FORMAT=json` switches to JSON lines; `RUST_LOG` sets the filter.
pub fn init_tracing() {
    use tracing_subscriber::EnvFilter;
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let builder = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(false);
    if std::env::var("LOG_FORMAT").is_ok_and(|v| v == "json") {
        builder.json().flatten_event(true).init();
    } else {
        builder.init();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_recorded_metrics() {
        let t = Telemetry::new();
        t.observe("a", 120.0, true, 10, 5, 0.002);
        t.observe("a", 50.0, false, 0, 0, 0.0);
        t.set_breaker("a", CircuitState::Open);
        t.cache_hit();
        t.failovers(2);
        let out = t.render();
        assert!(out.contains(r#"mir_backend_requests_total{backend="a",outcome="ok"} 1"#));
        assert!(out.contains(r#"mir_backend_requests_total{backend="a",outcome="error"} 1"#));
        assert!(out.contains(r#"mir_circuit_state{backend="a"} 2"#));
        assert!(out.contains("mir_cache_hits_total 1"));
        assert!(out.contains("mir_failovers_total 2"));
        assert!(out.contains(r#"mir_tokens_total{backend="a",direction="input"} 10"#));
    }

    #[tokio::test]
    async fn serves_metrics_over_http() {
        let t = Arc::new(Telemetry::new());
        t.cache_hit();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = HttpRouter::new()
            .route("/metrics", get(metrics_handler))
            .with_state(t);
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let body = reqwest::get(format!("http://{addr}/metrics"))
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(body.contains("mir_cache_hits_total 1"));
    }
}
