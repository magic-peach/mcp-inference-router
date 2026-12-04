//! End-to-end routing against a real model server. Ignored by default; run
//! with a local Ollama server and
//!
//!     cargo test --test live_router -- --ignored --nocapture
//!
//! Ollama serves two APIs, so one server is enough to exercise the full
//! router over real HTTP with two different adapters:
//!
//! - `broken-openai`: the OpenAI adapter pointed at Ollama's `/v1` endpoint
//!   with a model that does not exist. It scores best, so it is tried first,
//!   and fails with a real HTTP 404 that must be treated as permanent.
//! - `ollama-openai`: the OpenAI adapter against Ollama's `/v1` with a real
//!   model. This checks the OpenAI wire format against a real server rather
//!   than a recorded one.
//! - `ollama-native`: the native `/api/chat` adapter, as a last fallback.
//!
//! The test skips (passes with a note) when no server is reachable or the
//! model is not pulled. Set LIVE_OLLAMA_MODEL to pick the model (default
//! `llama3.2`) and OLLAMA_URL to point at another server.
//!
//! This file holds a single test on purpose: it sets an environment variable,
//! which is only sound while no other thread reads the environment.

use std::sync::Arc;

use mcp_inference_router::config::RouterConfig;
use mcp_inference_router::router::{RouteRequest, Router};
use mcp_inference_router::telemetry::Telemetry;

const KEY_ENV: &str = "LIVE_ROUTER_OLLAMA_KEY";

fn config(base: &str, model: &str, db: &str) -> String {
    format!(
        r#"
[server]
db_path = "{db}"
metrics_addr = ""

# A cold model load can take tens of seconds, which at the default latency
# weight would outweigh a 100% error rate. Keep latency a tie-breaker here.
[scoring]
w_cost = 1000.0
w_latency = 0.00001
w_errors = 5.0

[retry]
max_attempts = 2
base_delay_ms = 10
max_delay_ms = 50

[[backends]]
name = "broken-openai"
kind = "openai"
model = "no-such-model-mir-live-test"
tier = "economy"
base_url = "{base}/v1"
api_key_env = "{KEY_ENV}"
expected_latency_ms = 10

[[backends]]
name = "ollama-openai"
kind = "openai"
model = "{model}"
tier = "local"
base_url = "{base}/v1"
api_key_env = "{KEY_ENV}"
timeout_ms = 300000
expected_latency_ms = 1000

[[backends]]
name = "ollama-native"
kind = "ollama"
model = "{model}"
tier = "local"
base_url = "{base}"
timeout_ms = 300000
expected_latency_ms = 2000
"#
    )
}

async fn model_available(base: &str, model: &str) -> Result<bool, reqwest::Error> {
    let tags: serde_json::Value = reqwest::get(format!("{base}/api/tags"))
        .await?
        .json()
        .await?;
    let wanted = if model.contains(':') {
        model.to_string()
    } else {
        format!("{model}:latest")
    };
    Ok(tags["models"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|m| m["name"].as_str() == Some(wanted.as_str())))
}

#[tokio::test]
#[ignore = "needs a local Ollama server"]
async fn live_router_failover_cache_and_restart() {
    let base = std::env::var("OLLAMA_URL").unwrap_or_else(|_| "http://localhost:11434".into());
    let base = base.trim_end_matches('/').to_string();
    let model = std::env::var("LIVE_OLLAMA_MODEL").unwrap_or_else(|_| "llama3.2".into());

    match model_available(&base, &model).await {
        Err(e) => {
            eprintln!("SKIP live_router: no Ollama server at {base} ({e})");
            return;
        }
        Ok(false) => {
            eprintln!("SKIP live_router: model {model} not pulled (ollama pull {model})");
            return;
        }
        Ok(true) => {}
    }

    // Ollama ignores the bearer token, but the OpenAI adapter needs one to
    // count as configured.
    // SAFETY: this is the only test in this binary, and #[tokio::test] runs
    // on a current-thread runtime, so no other thread reads the environment.
    unsafe { std::env::set_var(KEY_ENV, "ollama") };

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("live.db");
    let toml = config(&base, &model, db.to_str().unwrap());
    let req = RouteRequest {
        prompt: "Reply with exactly the word: pong".into(),
        max_tokens: Some(20),
        ..Default::default()
    };

    {
        let router = Router::from_config(
            RouterConfig::from_toml(&toml).unwrap(),
            Arc::new(Telemetry::new()),
        )
        .await
        .unwrap();

        // 1. Failover over real HTTP: the broken backend scores best, fails
        //    with a 404, is not retried, and the OpenAI-compatible one answers.
        let out = router.route(req.clone()).await.expect("route failed");
        eprintln!(
            "routed to {} ({}) in {:.0} ms, {} in / {} out tokens, failovers {}: {:?}",
            out.backend,
            out.model,
            out.latency_ms,
            out.input_tokens,
            out.output_tokens,
            out.failovers,
            out.response.trim()
        );
        for a in &out.attempts {
            eprintln!(
                "  attempt {}#{} ok={} {:?}",
                a.backend, a.attempt, a.ok, a.error
            );
        }
        assert_eq!(out.backend, "ollama-openai");
        assert_eq!(out.failovers, 1);
        assert!(!out.cached);
        assert!(!out.response.trim().is_empty());
        assert!(out.input_tokens > 0, "OpenAI-format usage not parsed");

        let broken: Vec<_> = out
            .attempts
            .iter()
            .filter(|a| a.backend == "broken-openai")
            .collect();
        assert_eq!(
            broken.len(),
            1,
            "a 404 is permanent and must not be retried"
        );
        let err = broken[0].error.as_deref().unwrap_or_default();
        assert!(
            err.starts_with("permanent") && err.contains("404"),
            "unexpected error: {err}"
        );

        // 2. The same request is served from the cache without a call.
        let again = router.route(req.clone()).await.unwrap();
        assert!(again.cached);
        assert_eq!(again.response, out.response);
        assert_eq!(again.backend, "ollama-openai");

        let m = router.get_metrics();
        let totals = |name: &str| {
            m.backends
                .iter()
                .find(|b| b.name == name)
                .map(|b| b.totals)
                .unwrap()
        };
        assert_eq!(totals("broken-openai").errors, 1);
        assert_eq!(totals("ollama-openai").requests, 1);
        assert_eq!(m.cache_hits, 1);

        router.flush().await;
    }

    // 3. A new process on the same database remembers the failure and the
    //    success, so the broken backend now ranks behind the working one.
    let router = Router::from_config(
        RouterConfig::from_toml(&toml).unwrap(),
        Arc::new(Telemetry::new()),
    )
    .await
    .unwrap();
    let m = router.get_metrics();
    let restored = m
        .backends
        .iter()
        .find(|b| b.name == "broken-openai")
        .unwrap();
    assert_eq!(restored.totals.errors, 1);
    assert!(restored.window.error_rate > 0.99);

    let after = router.route(req).await.unwrap();
    assert!(!after.cached, "the cache is per process");
    // Which working backend wins depends on the restored latencies (a cold
    // model load can make ollama-native's 2 s prior look faster); the point
    // is that the broken one is no longer tried first.
    assert_ne!(after.backend, "broken-openai");
    assert_eq!(
        after.failovers, 0,
        "restored error rate should rank the broken backend last"
    );
    assert!(after.attempts.iter().all(|a| a.backend != "broken-openai"));
    eprintln!(
        "after restart: {} answered first, in {:.0} ms",
        after.backend, after.latency_ms
    );
}
