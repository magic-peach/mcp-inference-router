//! End-to-end routing tests over mock backends.

use std::sync::Arc;
use std::time::Duration;

use mcp_inference_router::backend::Backend;
use mcp_inference_router::backend::mock::{MockBackend, MockBehavior};
use mcp_inference_router::breaker::CircuitState;
use mcp_inference_router::config::RouterConfig;
use mcp_inference_router::router::{RouteError, RouteRequest, Router};
use mcp_inference_router::store::Store;
use mcp_inference_router::telemetry::Telemetry;

/// Two backends: `cheap` (scores best) and `steady` (pricier).
const CONFIG: &str = r#"
[breaker]
failure_threshold = 3
open_ms = 200
half_open_max_calls = 1
success_threshold = 1

[retry]
max_attempts = 2
base_delay_ms = 1
max_delay_ms = 5

[cache]
enabled = false
ttl_secs = 60
max_entries = 100

[[backends]]
name = "cheap"
kind = "mock"
model = "mock-cheap"
tier = "economy"
expected_latency_ms = 10
mock = { latency_ms = 1 }

[[backends]]
name = "steady"
kind = "mock"
model = "mock-steady"
tier = "premium"
expected_latency_ms = 10
input_usd_per_mtok = 10.0
output_usd_per_mtok = 30.0
mock = { latency_ms = 1 }
"#;

struct Fixture {
    router: Router,
    cheap: Arc<MockBackend>,
    steady: Arc<MockBackend>,
}

async fn fixture_with(config: &str, store: Store) -> Fixture {
    let cfg = RouterConfig::from_toml(config).unwrap();
    let cheap = Arc::new(MockBackend::new("cheap", "economy", 1, (0.0, 0.0)));
    let steady = Arc::new(MockBackend::new("steady", "premium", 1, (10.0, 30.0)));
    let backends: Vec<Arc<dyn Backend>> = vec![cheap.clone(), steady.clone()];
    let router = Router::with_backends(cfg, backends, store, Arc::new(Telemetry::new()))
        .await
        .unwrap();
    Fixture {
        router,
        cheap,
        steady,
    }
}

async fn fixture() -> Fixture {
    fixture_with(CONFIG, Store::open(":memory:").await.unwrap()).await
}

fn req(prompt: &str) -> RouteRequest {
    RouteRequest {
        prompt: prompt.into(),
        max_tokens: Some(32),
        ..Default::default()
    }
}

/// Only `cheap` costs nothing, so this pins the request to it.
fn free_only(prompt: &str) -> RouteRequest {
    RouteRequest {
        max_cost_usd: Some(0.0),
        ..req(prompt)
    }
}

#[tokio::test]
async fn error_rate_steers_traffic_away_before_the_breaker_trips() {
    let f = fixture().await;
    f.cheap.set_behavior(MockBehavior::Down);
    f.router.route(req("a")).await.unwrap();
    // `cheap` has 2 failures (breaker still closed) but a 100% error rate,
    // so `steady` now ranks first and `cheap` is not called at all.
    let out = f.router.route(req("b")).await.unwrap();
    assert_eq!(out.backend, "steady");
    assert_eq!(out.failovers, 0);
    assert_eq!(f.cheap.calls(), 2);
    assert_eq!(breaker_state(&f.router, "cheap"), CircuitState::Closed);
}

fn breaker_state(r: &Router, name: &str) -> CircuitState {
    r.list_backends()
        .into_iter()
        .find(|b| b.name == name)
        .unwrap()
        .circuit_state
}

#[tokio::test]
async fn prefers_the_best_scoring_backend() {
    let f = fixture().await;
    let out = f.router.route(req("hello")).await.unwrap();
    assert_eq!(out.backend, "cheap");
    assert_eq!(out.failovers, 0);
    assert_eq!(out.cost_usd, 0.0);
}

#[tokio::test]
async fn fails_over_when_the_preferred_backend_is_down() {
    let f = fixture().await;
    f.cheap.set_behavior(MockBehavior::Down);

    let out = f.router.route(req("hello")).await.unwrap();
    assert_eq!(out.backend, "steady");
    assert_eq!(out.failovers, 1);
    // Retried once on `cheap` (transient error), then moved on.
    let tried: Vec<_> = out
        .attempts
        .iter()
        .map(|a| (a.backend.as_str(), a.ok))
        .collect();
    assert_eq!(
        tried,
        vec![("cheap", false), ("cheap", false), ("steady", true)]
    );
    assert!(out.cost_usd > 0.0);
    assert_eq!(f.router.get_metrics().failovers, 1);
}

#[tokio::test]
async fn permanent_errors_skip_retries() {
    let f = fixture().await;
    f.cheap.set_behavior(MockBehavior::Reject);
    let out = f.router.route(req("hello")).await.unwrap();
    assert_eq!(out.backend, "steady");
    assert_eq!(f.cheap.calls(), 1);
}

#[tokio::test]
async fn breaker_opens_then_recovers_through_half_open() {
    let f = fixture().await;
    f.cheap.set_behavior(MockBehavior::Down);

    // Pin requests to `cheap` (the only free backend); otherwise its rising
    // error rate would already steer traffic to `steady` via the score.
    // 2 attempts per request, threshold 3: opens during the second request.
    assert!(f.router.route(free_only("a")).await.is_err());
    assert!(f.router.route(free_only("b")).await.is_err());
    assert_eq!(breaker_state(&f.router, "cheap"), CircuitState::Open);
    assert_eq!(f.cheap.calls(), 3);
    let calls_when_opened = f.cheap.calls();

    // While open, `cheap` is skipped entirely.
    let out = f.router.route(req("c")).await.unwrap();
    assert_eq!(out.backend, "steady");
    assert_eq!(out.failovers, 0);
    assert_eq!(f.cheap.calls(), calls_when_opened);

    // After the cool-down a probe goes through and closes the breaker.
    f.cheap.set_behavior(MockBehavior::Normal);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(breaker_state(&f.router, "cheap"), CircuitState::HalfOpen);
    let out = f.router.route(free_only("d")).await.unwrap();
    assert_eq!(out.backend, "cheap");
    assert_eq!(breaker_state(&f.router, "cheap"), CircuitState::Closed);
}

#[tokio::test]
async fn all_backends_down_returns_every_attempt() {
    let f = fixture().await;
    f.cheap.set_behavior(MockBehavior::Down);
    f.steady.set_behavior(MockBehavior::Down);
    match f.router.route(req("x")).await {
        Err(RouteError::AllFailed { attempts }) => assert_eq!(attempts.len(), 4),
        other => panic!("expected AllFailed, got {other:?}"),
    }
}

#[tokio::test]
async fn max_cost_filters_out_paid_backends() {
    let f = fixture().await;
    f.cheap.set_behavior(MockBehavior::Down);
    let mut r = req("hello");
    r.max_cost_usd = Some(0.0);
    // Only `cheap` fits the cost limit, and it is down, so there is nothing
    // to fall back to.
    assert!(matches!(
        f.router.route(r).await,
        Err(RouteError::AllFailed { .. })
    ));
    assert_eq!(f.steady.calls(), 0);
}

#[tokio::test]
async fn policy_restricts_tiers_by_task_type() {
    let cfg =
        format!("[policy]\ncode = [\"premium\"]\ndefault = [\"economy\", \"premium\"]\n{CONFIG}");
    let f = fixture_with(&cfg, Store::open(":memory:").await.unwrap()).await;

    let mut r = req("write a function");
    r.task_type = Some("code".into());
    assert_eq!(f.router.route(r).await.unwrap().backend, "steady");
    assert_eq!(f.router.route(req("hi")).await.unwrap().backend, "cheap");
}

#[tokio::test]
async fn budget_rejects_or_downgrades() {
    let budget = |mode: &str| {
        format!(
            "[budget]\ndaily_usd = 0.000001\non_exceeded = \"{mode}\"\ndowngrade_tiers = [\"economy\"]\n\n[policy]\ndefault = [\"premium\"]\n{CONFIG}"
        )
    };

    let f = fixture_with(&budget("reject"), Store::open(":memory:").await.unwrap()).await;
    assert!(matches!(
        f.router.route(req("hello")).await,
        Err(RouteError::BudgetExceeded { .. })
    ));

    let f = fixture_with(&budget("downgrade"), Store::open(":memory:").await.unwrap()).await;
    let out = f.router.route(req("hello")).await.unwrap();
    assert_eq!(out.backend, "cheap");
    assert!(out.downgraded);
}

#[tokio::test]
async fn cache_serves_repeat_prompts_for_free() {
    let cfg = CONFIG.replace("enabled = false", "enabled = true");
    let f = fixture_with(&cfg, Store::open(":memory:").await.unwrap()).await;
    let first = f.router.route(req("same")).await.unwrap();
    let second = f.router.route(req("same")).await.unwrap();
    assert!(!first.cached);
    assert!(second.cached);
    assert_eq!(second.response, first.response);
    assert_eq!(second.cost_usd, 0.0);
    assert_eq!(f.cheap.calls(), 1);
}

#[tokio::test]
async fn breaker_and_metrics_survive_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("router.db");
    let db = db.to_str().unwrap();
    let cfg = CONFIG.replace("open_ms = 200", "open_ms = 60000");

    {
        let f = fixture_with(&cfg, Store::open(db).await.unwrap()).await;
        f.cheap.set_behavior(MockBehavior::Down);
        assert!(f.router.route(free_only("a")).await.is_err());
        assert!(f.router.route(free_only("b")).await.is_err());
        assert_eq!(breaker_state(&f.router, "cheap"), CircuitState::Open);
        f.router.route(req("paid")).await.unwrap();
        f.router.flush().await;
    }

    // A new process: fresh mocks, same database.
    let f = fixture_with(&cfg, Store::open(db).await.unwrap()).await;
    assert_eq!(breaker_state(&f.router, "cheap"), CircuitState::Open);
    let m = f.router.get_metrics();
    let cheap = m.backends.iter().find(|b| b.name == "cheap").unwrap();
    assert_eq!(cheap.totals.errors, 3);
    assert!((cheap.window.error_rate - 1.0).abs() < 1e-9);
    assert!(m.spend_today_usd > 0.0);

    // The restored open breaker keeps traffic off `cheap`.
    let out = f.router.route(req("c")).await.unwrap();
    assert_eq!(out.backend, "steady");
    assert_eq!(f.cheap.calls(), 0);
}

#[tokio::test]
async fn budget_pressure_keeps_downgrade_tiers_as_fallback() {
    // Policy allows economy + premium. The cap makes `steady` (premium)
    // unaffordable, leaving only `cheap`; when `cheap` fails, the router
    // must still fall back to the local downgrade tier instead of failing.
    let cfg = format!(
        "[budget]\ndaily_usd = 0.000001\non_exceeded = \"downgrade\"\ndowngrade_tiers = [\"local\"]\n\n\
         [policy]\ndefault = [\"economy\", \"premium\"]\n{CONFIG}"
    );
    let cfg = RouterConfig::from_toml(&cfg).unwrap();
    let cheap = Arc::new(MockBackend::new("cheap", "economy", 1, (0.0, 0.0)));
    let steady = Arc::new(MockBackend::new("steady", "premium", 1, (10.0, 30.0)));
    let spare = Arc::new(MockBackend::new("spare", "local", 1, (0.0, 0.0)));
    let backends: Vec<Arc<dyn Backend>> = vec![cheap.clone(), steady.clone(), spare.clone()];
    let router = Router::with_backends(
        cfg,
        backends,
        Store::open(":memory:").await.unwrap(),
        Arc::new(Telemetry::new()),
    )
    .await
    .unwrap();

    // Healthy: `cheap` answers and nothing is downgraded.
    let out = router.route(req("a")).await.unwrap();
    assert_eq!(out.backend, "cheap");
    assert!(!out.downgraded);

    cheap.set_behavior(MockBehavior::Down);
    let out = router.route(req("b")).await.unwrap();
    assert_eq!(out.backend, "spare");
    assert!(out.downgraded);
    assert_eq!(out.failovers, 1);
    assert_eq!(steady.calls(), 0);
}

// ---- structured output, explain, tenants, batch, chaos ----

fn job_schema() -> serde_json::Value {
    serde_json::json!({
        "type": "object",
        "required": ["title", "employment_type", "stipend_inr_month"],
        "properties": {
            "title": {"type": "string"},
            "employment_type": {"enum": ["internship", "full_time"]},
            "stipend_inr_month": {"type": "integer", "minimum": 0}
        }
    })
}

#[tokio::test]
async fn invalid_structured_output_fails_over_without_tripping_the_breaker() {
    let f = fixture().await;
    f.cheap.set_behavior(MockBehavior::Garbage);
    let out = f
        .router
        .route(RouteRequest {
            response_schema: Some(job_schema()),
            ..req("extract the job")
        })
        .await
        .unwrap();
    assert_eq!(out.backend, "steady");
    assert_eq!(out.failovers, 1);
    assert_eq!(out.attempts[0].failure.as_deref(), Some("invalid_output"));
    // Bad output is not retried as-is: one repair call, which also fails
    // (`garbage` never produces JSON), then failover.
    assert_eq!(f.cheap.calls(), 2);
    assert!(out.attempts[1].repair);
    assert!(!out.attempts[0].repaired);
    let parsed = out.parsed.expect("validated JSON");
    assert_eq!(parsed["employment_type"], "internship");
    // The backend is reachable, so its breaker stays closed...
    let cheap = f
        .router
        .list_backends()
        .into_iter()
        .find(|b| b.name == "cheap")
        .unwrap();
    assert_eq!(cheap.circuit_state, CircuitState::Closed);
    // ...but the bad reply counts against its error rate.
    assert!(cheap.score_inputs.error_rate > 0.0);
    let m = f.router.get_metrics();
    assert_eq!(m.invalid_outputs, 2);
    assert_eq!((m.repairs, m.repairs_succeeded), (1, 0));
}

#[tokio::test]
async fn invalid_output_is_repaired_on_the_same_backend_before_failover() {
    let f = fixture().await;
    f.cheap.set_behavior(MockBehavior::GarbageOnce);
    let out = f
        .router
        .route(RouteRequest {
            response_schema: Some(job_schema()),
            ..req("extract the job")
        })
        .await
        .unwrap();
    // The repair worked, so the pricier backend was never called.
    assert_eq!(out.backend, "cheap");
    assert_eq!(out.failovers, 0);
    assert_eq!(f.steady.calls(), 0);
    assert_eq!(out.attempts.len(), 2);
    let (first, fix) = (&out.attempts[0], &out.attempts[1]);
    assert_eq!(first.failure.as_deref(), Some("invalid_output"));
    assert!(first.repaired && !first.repair);
    assert!(fix.ok && fix.repair);
    assert!(out.parsed.unwrap()["stipend_inr_month"].is_i64());
    let m = f.router.get_metrics();
    assert_eq!(
        (m.invalid_outputs, m.repairs, m.repairs_succeeded),
        (1, 1, 1)
    );
}

#[tokio::test]
async fn repair_attempts_zero_fails_over_straight_away() {
    let cfg = format!("[structured]\nrepair_attempts = 0\n{CONFIG}");
    let f = fixture_with(&cfg, Store::open(":memory:").await.unwrap()).await;
    f.cheap.set_behavior(MockBehavior::GarbageOnce);
    let out = f
        .router
        .route(RouteRequest {
            response_schema: Some(job_schema()),
            ..req("extract the job")
        })
        .await
        .unwrap();
    assert_eq!(out.backend, "steady");
    assert_eq!(f.cheap.calls(), 1);
    assert_eq!(f.router.get_metrics().repairs, 0);
}

/// `cheap` priced like the demo's economy backend, so costs are real numbers.
async fn priced_fixture(config: &str) -> Fixture {
    let cfg = RouterConfig::from_toml(config).unwrap();
    let cheap = Arc::new(MockBackend::new("cheap", "economy", 1, (0.17, 0.36)));
    let steady = Arc::new(MockBackend::new("steady", "premium", 1, (10.0, 30.0)));
    let backends: Vec<Arc<dyn Backend>> = vec![cheap.clone(), steady.clone()];
    let router = Router::with_backends(
        cfg,
        backends,
        Store::open(":memory:").await.unwrap(),
        Arc::new(Telemetry::new()),
    )
    .await
    .unwrap();
    Fixture {
        router,
        cheap,
        steady,
    }
}

#[tokio::test]
async fn a_repair_costs_less_than_failing_over() {
    // The same bad first reply, two policies: repair on `cheap`, or fail
    // over to `steady`. Both bill the invalid reply; the difference is the
    // second call.
    let route = |f: Fixture| async move {
        f.cheap.set_behavior(MockBehavior::GarbageOnce);
        let out = f
            .router
            .route(RouteRequest {
                response_schema: Some(job_schema()),
                ..req("extract the job")
            })
            .await
            .unwrap();
        let billed: f64 = out.attempts.iter().map(|a| a.cost_usd).sum();
        assert!((out.cost_usd - billed).abs() < 1e-12);
        assert!((f.router.get_metrics().spend_today_usd - billed).abs() < 1e-12);
        out
    };
    let repaired = route(priced_fixture(CONFIG).await).await;
    let no_repair = format!("[structured]\nrepair_attempts = 0\n{CONFIG}");
    let failed_over = route(priced_fixture(&no_repair).await).await;
    assert_eq!(repaired.backend, "cheap");
    assert_eq!(failed_over.backend, "steady");
    assert!(
        repaired.attempts[0].cost_usd > 0.0,
        "the invalid reply is billed"
    );
    assert!(
        repaired.cost_usd < failed_over.cost_usd,
        "repair ${} vs failover ${}",
        repaired.cost_usd,
        failed_over.cost_usd
    );
}

#[tokio::test]
async fn an_invalid_schema_is_rejected_up_front() {
    let f = fixture().await;
    let err = f
        .router
        .route(RouteRequest {
            response_schema: Some(serde_json::json!({"type": 12})),
            ..req("x")
        })
        .await
        .unwrap_err();
    assert!(matches!(err, RouteError::InvalidSchema(_)), "{err}");
    assert_eq!(f.cheap.calls() + f.steady.calls(), 0);
}

#[tokio::test]
async fn explain_ranks_and_gives_a_reason_for_every_exclusion() {
    let f = fixture().await;
    let ex = f.router.explain(&free_only("x"));
    assert_eq!(ex.ranked.len(), 1);
    assert_eq!(ex.ranked[0].backend, "cheap");
    assert_eq!(ex.excluded.len(), 1);
    assert_eq!(ex.excluded[0].backend, "steady");
    assert!(
        ex.excluded[0].reason.contains("max_cost"),
        "{:?}",
        ex.excluded
    );
    // A dry run calls nothing.
    assert_eq!(f.cheap.calls() + f.steady.calls(), 0);
}

#[tokio::test]
async fn spend_is_attributed_per_tenant_and_capped() {
    let cfg = format!(
        "[budget]\ndaily_usd = 0\non_exceeded = \"reject\"\nper_tenant_daily_usd = 0.0001\n{CONFIG}"
    );
    let f = fixture_with(&cfg, Store::open(":memory:").await.unwrap()).await;
    f.cheap.set_behavior(MockBehavior::Down);
    // `steady` costs ~$0.001 a call, over the $0.0001 tenant cap.
    let r = |t: &str| RouteRequest {
        tenant: Some(t.into()),
        ..req("hello")
    };
    f.router.route(r("candidate-1")).await.unwrap();
    let err = f.router.route(r("candidate-1")).await.unwrap_err();
    assert!(
        matches!(err, RouteError::TenantBudgetExceeded { .. }),
        "{err}"
    );
    // Another tenant is unaffected.
    f.router.route(r("candidate-2")).await.unwrap();
    let usage = f.router.tenants();
    assert_eq!(usage.len(), 2);
    assert!(usage.iter().all(|t| t.spend_usd > 0.0 && t.requests == 1));
}

#[tokio::test]
async fn batch_keeps_order_and_survives_failures() {
    let f = fixture().await;
    let reqs: Vec<RouteRequest> = (0..6)
        .map(|i| RouteRequest {
            max_cost_usd: Some(if i == 3 { -1.0 } else { 1.0 }),
            ..req(&format!("posting {i}"))
        })
        .collect();
    let report = f.router.route_batch(reqs, 3).await;
    assert_eq!(report.results.len(), 6);
    assert!(report.results.iter().enumerate().all(|(i, r)| r.index == i));
    assert_eq!(report.succeeded, 5);
    assert_eq!(report.failed, 1);
    assert!(!report.results[3].ok);
}

#[tokio::test]
async fn chaos_changes_mock_behaviour_and_emits_events() {
    let f = fixture().await;
    let mut rx = f.router.events().subscribe();
    f.router.set_chaos("cheap", "down").unwrap();
    assert!(f.router.set_chaos("cheap", "melt").is_err());
    assert!(f.router.set_chaos("nope", "down").is_err());
    let out = f.router.route(req("hi")).await.unwrap();
    assert_eq!(out.backend, "steady");
    let mut kinds = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        kinds.push(
            serde_json::to_value(&ev).unwrap()["type"]
                .as_str()
                .unwrap()
                .to_string(),
        );
    }
    for k in ["chaos", "started", "ranked", "attempt", "routed"] {
        assert!(kinds.iter().any(|x| x == k), "missing {k} in {kinds:?}");
    }
}

#[tokio::test]
async fn request_ids_and_decisions_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("ids.db");
    let db = db.to_str().unwrap();

    let first = fixture_with(CONFIG, Store::open(db).await.unwrap()).await;
    first.cheap.set_behavior(MockBehavior::Down);
    let a = first.router.route(req("before restart")).await.unwrap();
    first.router.flush().await;
    drop(first);

    let second = fixture_with(CONFIG, Store::open(db).await.unwrap()).await;
    let b = second.router.route(req("after restart")).await.unwrap();
    assert!(
        b.request_id > a.request_id,
        "ids restart from 1 otherwise: {} then {}",
        a.request_id,
        b.request_id
    );
    // The old decision is still there, read back from SQLite.
    let old = second.router.decision(a.request_id).await.expect("stored");
    assert_eq!(old["backend"], "steady");
    assert_eq!(old["failovers"], 1);
    assert_eq!(old["attempts"].as_array().unwrap().len(), 3);
    assert_eq!(
        second.router.latest_decision().await.unwrap()["request_id"],
        b.request_id
    );
}

#[tokio::test]
async fn a_rejected_request_still_records_why() {
    let f = fixture().await;
    f.router
        .route(RouteRequest {
            max_latency_ms: Some(0),
            ..req("impossible")
        })
        .await
        .unwrap_err();
    let d = f.router.latest_decision().await.unwrap();
    assert_eq!(d["outcome"], "failed");
    let reasons: Vec<&str> = d["excluded"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["reason"].as_str().unwrap())
        .collect();
    assert_eq!(reasons.len(), 2, "{d}");
    assert!(
        reasons.iter().all(|r| r.contains("max_latency")),
        "{reasons:?}"
    );
}
