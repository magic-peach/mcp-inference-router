//! Wire-format tests for the HTTP adapters against a local mock server.

use std::time::Duration;

use mcp_inference_router::backend::{self, CompletionRequest};
use mcp_inference_router::config::{BackendConfig, BackendKind};
use serde_json::json;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn cfg(kind: BackendKind, base_url: String, key_env: Option<&str>) -> BackendConfig {
    BackendConfig {
        name: "t".into(),
        kind,
        model: "m".into(),
        tier: "standard".into(),
        base_url: Some(base_url),
        api_key_env: key_env.map(str::to_string),
        input_usd_per_mtok: 1.0,
        output_usd_per_mtok: 2.0,
        timeout_ms: 5_000,
        expected_latency_ms: 100.0,
        enabled: true,
        mock: None,
    }
}

fn req() -> CompletionRequest {
    CompletionRequest {
        prompt: "hi".into(),
        max_tokens: 32,
        timeout: Duration::from_secs(5),
        response_schema: None,
        repair: false,
    }
}

// Each test uses its own env var name so tests can run in parallel.
fn set_env(var: &str) {
    // SAFETY: each var name is unique to one test and set before any read.
    unsafe { std::env::set_var(var, "test-key") };
}

#[tokio::test]
async fn openai_parses_text_and_usage() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .and(header("authorization", "Bearer test-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "choices": [{"message": {"role": "assistant", "content": "hello"}}],
            "usage": {"prompt_tokens": 7, "completion_tokens": 3}
        })))
        .mount(&server)
        .await;

    set_env("MIR_TEST_OPENAI_KEY");
    let b = backend::build(
        &cfg(
            BackendKind::Openai,
            server.uri(),
            Some("MIR_TEST_OPENAI_KEY"),
        ),
        &reqwest::Client::new(),
    );
    let r = b.complete(&req()).await.unwrap();
    assert_eq!(r.text, "hello");
    assert_eq!((r.input_tokens, r.output_tokens), (7, 3));
    assert!((b.cost_usd(7, 3) - 13.0 / 1e6).abs() < 1e-12);
}

/// Shape Groq returns when gpt-oss spends max_tokens on reasoning.
#[tokio::test]
async fn openai_empty_completion_is_permanent() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "choices": [{
                "message": {"role": "assistant", "content": "", "reasoning": "We need to"},
                "finish_reason": "length"
            }],
            "usage": {"prompt_tokens": 76, "completion_tokens": 16}
        })))
        .mount(&server)
        .await;

    set_env("MIR_TEST_OPENAI_EMPTY_KEY");
    let b = backend::build(
        &cfg(
            BackendKind::Groq,
            server.uri(),
            Some("MIR_TEST_OPENAI_EMPTY_KEY"),
        ),
        &reqwest::Client::new(),
    );
    let err = b.complete(&req()).await.unwrap_err();
    assert!(
        !err.is_transient(),
        "retrying would give the same empty answer"
    );
    assert!(err.to_string().contains("finish_reason: length"), "{err}");
}

#[tokio::test]
async fn anthropic_parses_text_blocks() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .and(header("x-api-key", "test-key"))
        .and(header("anthropic-version", "2023-06-01"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "content": [{"type": "text", "text": "hel"}, {"type": "text", "text": "lo"}],
            "usage": {"input_tokens": 5, "output_tokens": 2}
        })))
        .mount(&server)
        .await;

    set_env("MIR_TEST_ANTHROPIC_KEY");
    let b = backend::build(
        &cfg(
            BackendKind::Anthropic,
            server.uri(),
            Some("MIR_TEST_ANTHROPIC_KEY"),
        ),
        &reqwest::Client::new(),
    );
    let r = b.complete(&req()).await.unwrap();
    assert_eq!(r.text, "hello");
    assert_eq!((r.input_tokens, r.output_tokens), (5, 2));
}

#[tokio::test]
async fn ollama_parses_eval_counts() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/chat"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "message": {"role": "assistant", "content": "local"},
            "prompt_eval_count": 4,
            "eval_count": 9
        })))
        .mount(&server)
        .await;

    let b = backend::build(
        &cfg(BackendKind::Ollama, server.uri(), None),
        &reqwest::Client::new(),
    );
    let r = b.complete(&req()).await.unwrap();
    assert_eq!(r.text, "local");
    assert_eq!((r.input_tokens, r.output_tokens), (4, 9));
}

#[tokio::test]
async fn status_codes_map_to_transient_or_permanent() {
    let server = MockServer::start().await;
    Mock::given(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&server)
        .await;

    set_env("MIR_TEST_GROQ_KEY");
    let b = backend::build(
        &cfg(BackendKind::Groq, server.uri(), Some("MIR_TEST_GROQ_KEY")),
        &reqwest::Client::new(),
    );
    assert!(b.is_configured());
    assert!(b.complete(&req()).await.unwrap_err().is_transient());
    assert!(!b.complete(&req()).await.unwrap_err().is_transient());
}

#[tokio::test]
async fn missing_api_key_is_permanent() {
    let b = backend::build(
        &cfg(
            BackendKind::Openai,
            "http://127.0.0.1:1".into(),
            Some("MIR_TEST_DEFINITELY_UNSET"),
        ),
        &reqwest::Client::new(),
    );
    assert!(!b.is_configured());
    assert!(!b.complete(&req()).await.unwrap_err().is_transient());
}
