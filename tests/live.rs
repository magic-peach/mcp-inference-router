//! Live calls against the real providers. Ignored by default; run with
//!
//!     cargo test --test live -- --ignored --nocapture
//!
//! Each test skips (passes with a note) when its API key is unset or, for
//! Ollama, when no local server is reachable. Models can be overridden with
//! LIVE_OPENAI_MODEL, LIVE_ANTHROPIC_MODEL, LIVE_GROQ_MODEL, LIVE_OLLAMA_MODEL.

use std::time::{Duration, Instant};

use mcp_inference_router::backend::{self, CompletionRequest};
use mcp_inference_router::config::{BackendConfig, BackendKind};

fn cfg(
    kind: BackendKind,
    model_env: &str,
    default_model: &str,
    key_env: Option<&str>,
) -> BackendConfig {
    BackendConfig {
        name: format!("live-{kind:?}").to_lowercase(),
        kind,
        model: std::env::var(model_env)
            .ok()
            .filter(|m| !m.is_empty())
            .unwrap_or_else(|| default_model.into()),
        tier: "live".into(),
        base_url: None,
        api_key_env: key_env.map(str::to_string),
        input_usd_per_mtok: 0.0,
        output_usd_per_mtok: 0.0,
        timeout_ms: 120_000,
        expected_latency_ms: 1_000.0,
        enabled: true,
        mock: None,
    }
}

async fn run(c: BackendConfig) {
    if let Some(var) = &c.api_key_env
        && std::env::var(var).map_or(true, |v| v.is_empty())
    {
        eprintln!("SKIP {}: {var} not set", c.name);
        return;
    }
    let b = backend::build(&c, &reqwest::Client::new());
    let t = Instant::now();
    let r = b
        .complete(&CompletionRequest {
            prompt: "Reply with exactly the word: pong".into(),
            max_tokens: 200,
            timeout: Duration::from_secs(120),
            response_schema: None,
            repair: false,
        })
        .await
        .unwrap_or_else(|e| panic!("{} ({}) failed: {e}", c.name, c.model));
    eprintln!(
        "OK {} ({}) in {:.0} ms, {} in / {} out tokens: {:?}",
        c.name,
        c.model,
        t.elapsed().as_secs_f64() * 1e3,
        r.input_tokens,
        r.output_tokens,
        r.text.trim()
    );
    assert!(r.input_tokens > 0, "provider reported no usage");
}

#[tokio::test]
#[ignore = "live API call"]
async fn live_openai() {
    run(cfg(
        BackendKind::Openai,
        "LIVE_OPENAI_MODEL",
        "gpt-5-mini",
        Some("OPENAI_API_KEY"),
    ))
    .await;
}

#[tokio::test]
#[ignore = "live API call"]
async fn live_anthropic() {
    run(cfg(
        BackendKind::Anthropic,
        "LIVE_ANTHROPIC_MODEL",
        "claude-sonnet-5-5",
        Some("ANTHROPIC_API_KEY"),
    ))
    .await;
}

#[tokio::test]
#[ignore = "live API call"]
async fn live_groq() {
    run(cfg(
        BackendKind::Groq,
        "LIVE_GROQ_MODEL",
        "openai/gpt-oss-20b",
        Some("GROQ_API_KEY"),
    ))
    .await;
}

#[tokio::test]
#[ignore = "needs a local Ollama server"]
async fn live_ollama() {
    if reqwest::get("http://localhost:11434/api/tags")
        .await
        .is_err()
    {
        eprintln!("SKIP ollama: no server on localhost:11434");
        return;
    }
    run(cfg(
        BackendKind::Ollama,
        "LIVE_OLLAMA_MODEL",
        "llama3.2",
        None,
    ))
    .await;
}
