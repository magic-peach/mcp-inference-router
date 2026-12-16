//! Local web console: a small UI plus a JSON API over the same router the
//! MCP tools use, and the Prometheus `/metrics` endpoint.
//!
//! | Route | |
//! |---|---|
//! | `GET /` | the console UI |
//! | `GET /metrics` | Prometheus text format |
//! | `GET /api/backends` | `list_backends` plus each mock's chaos mode |
//! | `GET /api/metrics`, `GET /api/tenants` | `get_metrics`, `tenant_usage` |
//! | `POST /api/route`, `/api/explain`, `/api/batch` | the MCP tools, over HTTP |
//! | `POST /api/chaos` | `{"backend", "mode"}`; mock backends only |
//! | `GET /api/events` | server-sent events for every routing decision |
//! | `GET /api/decisions/latest`, `/api/decisions/{id}` | stored decisions, as `router://decisions/...` serves them |
//! | `GET /api/job_schema` | the job-posting extraction schema (shared with the `extract_job_fields` prompt) |
//!
//! It binds to `server.metrics_addr` (loopback by default). There is no
//! auth, so keep it on localhost: `/api/route` spends real money on real
//! backends.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router as HttpRouter};
use futures::Stream;
use serde::{Deserialize, Serialize};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;

use crate::router::{BackendStatus, Router};
use crate::server::{RouteBatchParams, RouteCompletionParams};
use crate::telemetry::Telemetry;

const INDEX_HTML: &str = include_str!("../console/index.html");

#[derive(Clone)]
struct AppState {
    router: Arc<Router>,
    telemetry: Arc<Telemetry>,
}

pub fn app(router: Arc<Router>, telemetry: Arc<Telemetry>) -> HttpRouter {
    HttpRouter::new()
        .route("/", get(index))
        .route("/metrics", get(metrics))
        .route("/api/backends", get(backends))
        .route("/api/metrics", get(api_metrics))
        .route("/api/tenants", get(tenants))
        .route("/api/route", post(route))
        .route("/api/explain", post(explain))
        .route("/api/batch", post(batch))
        .route("/api/chaos", post(chaos))
        .route("/api/events", get(events))
        .route("/api/decisions/latest", get(latest_decision))
        .route("/api/decisions/{id}", get(decision))
        .route("/api/job_schema", get(job_schema))
        .with_state(AppState { router, telemetry })
}

/// Serves the console until the process exits.
pub async fn serve(
    addr: &str,
    router: Arc<Router>,
    telemetry: Arc<Telemetry>,
) -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(addr = %listener.local_addr()?, "console and /metrics listening");
    axum::serve(listener, app(router, telemetry)).await?;
    Ok(())
}

async fn index() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn metrics(State(s): State<AppState>) -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        s.telemetry.render(),
    )
}

#[derive(Serialize)]
struct BackendRow {
    #[serde(flatten)]
    status: BackendStatus,
    /// Current chaos mode, or null for real backends.
    chaos: Option<&'static str>,
}

#[derive(Serialize)]
struct BackendsBody {
    backends: Vec<BackendRow>,
}

async fn backends(State(s): State<AppState>) -> Json<BackendsBody> {
    let modes = s.router.chaos_modes();
    let backends = s
        .router
        .list_backends()
        .into_iter()
        .map(|status| {
            let chaos = modes
                .iter()
                .find(|(n, _)| *n == status.name)
                .and_then(|(_, m)| *m);
            BackendRow { status, chaos }
        })
        .collect();
    Json(BackendsBody { backends })
}

async fn api_metrics(State(s): State<AppState>) -> impl IntoResponse {
    Json(s.router.get_metrics())
}

async fn tenants(State(s): State<AppState>) -> impl IntoResponse {
    Json(serde_json::json!({ "tenants": s.router.tenants() }))
}

fn error(status: StatusCode, msg: impl Into<String>) -> Response {
    (status, Json(serde_json::json!({ "error": msg.into() }))).into_response()
}

async fn route(State(s): State<AppState>, Json(p): Json<RouteCompletionParams>) -> Response {
    match s.router.route(p.into()).await {
        Ok(o) => Json(o).into_response(),
        Err(e) => error(StatusCode::BAD_GATEWAY, e.to_string()),
    }
}

async fn explain(State(s): State<AppState>, Json(p): Json<RouteCompletionParams>) -> Response {
    Json(s.router.explain(&p.into())).into_response()
}

async fn batch(State(s): State<AppState>, Json(p): Json<RouteBatchParams>) -> Response {
    if p.items.len() > 500 {
        return error(StatusCode::BAD_REQUEST, "at most 500 items per batch");
    }
    let (reqs, concurrency) = p.into_requests();
    Json(s.router.route_batch(reqs, concurrency).await).into_response()
}

#[derive(Deserialize)]
struct ChaosBody {
    backend: String,
    mode: String,
}

async fn chaos(State(s): State<AppState>, Json(b): Json<ChaosBody>) -> Response {
    match s.router.set_chaos(&b.backend, &b.mode) {
        Ok(()) => Json(serde_json::json!({ "backend": b.backend, "mode": b.mode })).into_response(),
        Err(e) => error(StatusCode::BAD_REQUEST, e),
    }
}

async fn latest_decision(State(s): State<AppState>) -> Response {
    match s.router.latest_decision().await {
        Some(d) => Json(d).into_response(),
        None => error(StatusCode::NOT_FOUND, "no requests routed yet"),
    }
}

async fn decision(State(s): State<AppState>, Path(id): Path<u64>) -> Response {
    match s.router.decision(id).await {
        Some(d) => Json(d).into_response(),
        None => error(StatusCode::NOT_FOUND, format!("no stored decision {id}")),
    }
}

async fn job_schema() -> Json<serde_json::Value> {
    Json(crate::job_schema::job_schema())
}

async fn events(State(s): State<AppState>) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let stream = BroadcastStream::new(s.router.events().subscribe()).filter_map(|ev| {
        // A lagging subscriber just skips the events it missed.
        let ev = ev.ok()?;
        Some(Ok(Event::default().json_data(ev).unwrap_or_default()))
    });
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
}
