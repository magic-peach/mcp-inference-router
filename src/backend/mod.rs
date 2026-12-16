//! The common `Backend` trait and its implementations.

pub mod anthropic;
pub mod mock;
pub mod ollama;
pub mod openai;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::config::{BackendConfig, BackendKind};

#[derive(Debug, Clone)]
pub struct CompletionRequest {
    pub prompt: String,
    pub max_tokens: u32,
    /// Per-call deadline; the router derives it from `max_latency_ms` or the
    /// backend's configured timeout.
    pub timeout: Duration,
    /// Set when the caller asked for structured output. Real adapters ignore
    /// it (the instruction is already in the prompt); the mock uses it to
    /// produce a matching JSON reply.
    pub response_schema: Option<serde_json::Value>,
    /// True when this call asks the backend to fix its own invalid reply.
    /// Real adapters ignore it (the repair is in the prompt); the mock's
    /// `garbage_once` mode uses it to answer the repair correctly.
    pub repair: bool,
}

#[derive(Debug, Clone)]
pub struct CompletionResponse {
    pub text: String,
    pub input_tokens: u32,
    pub output_tokens: u32,
}

#[derive(Debug, thiserror::Error)]
pub enum BackendError {
    /// Worth retrying: timeouts, connection errors, 429, 5xx.
    #[error("transient: {0}")]
    Transient(String),
    /// Not worth retrying on the same backend: bad auth, bad request, missing key.
    #[error("permanent: {0}")]
    Permanent(String),
}

impl BackendError {
    pub fn is_transient(&self) -> bool {
        matches!(self, BackendError::Transient(_))
    }

    pub(crate) fn from_status(status: reqwest::StatusCode, body: String) -> Self {
        let msg = format!("HTTP {status}: {}", truncate(&body, 300));
        if status.as_u16() == 429 || status.is_server_error() {
            BackendError::Transient(msg)
        } else {
            BackendError::Permanent(msg)
        }
    }

    pub(crate) fn from_reqwest(err: reqwest::Error) -> Self {
        if err.is_timeout() || err.is_connect() || err.is_request() {
            BackendError::Transient(err.to_string())
        } else {
            BackendError::Permanent(err.to_string())
        }
    }
}

fn truncate(s: &str, n: usize) -> &str {
    match s.char_indices().nth(n) {
        Some((i, _)) => &s[..i],
        None => s,
    }
}

#[async_trait]
pub trait Backend: Send + Sync {
    fn name(&self) -> &str;
    fn tier(&self) -> &str;
    fn model(&self) -> &str;
    /// USD per million input / output tokens.
    fn pricing(&self) -> (f64, f64);

    async fn complete(&self, req: &CompletionRequest) -> Result<CompletionResponse, BackendError>;

    /// False when required setup (e.g. an API key) is missing. The router
    /// skips such backends instead of counting their calls as errors.
    fn is_configured(&self) -> bool {
        true
    }

    /// The mock behind this backend, if it is one. Lets the console's chaos
    /// controls change a mock's behaviour at runtime.
    fn as_mock(&self) -> Option<&mock::MockBackend> {
        None
    }

    fn cost_usd(&self, input_tokens: u32, output_tokens: u32) -> f64 {
        let (inp, out) = self.pricing();
        (input_tokens as f64 * inp + output_tokens as f64 * out) / 1_000_000.0
    }
}

/// Rough token estimate (~4 chars/token) used before a call is made.
pub fn estimate_tokens(text: &str) -> u32 {
    (text.chars().count() as u32).div_ceil(4).max(1)
}

/// Shared fields every concrete backend carries.
#[derive(Debug, Clone)]
pub(crate) struct Meta {
    pub name: String,
    pub tier: String,
    pub model: String,
    pub pricing: (f64, f64),
}

impl Meta {
    fn from_config(cfg: &BackendConfig) -> Self {
        Self {
            name: cfg.name.clone(),
            tier: cfg.tier.clone(),
            model: cfg.model.clone(),
            pricing: (cfg.input_usd_per_mtok, cfg.output_usd_per_mtok),
        }
    }
}

/// Reads the API key named by `api_key_env`. A missing key is not fatal at
/// startup; the backend just fails permanently when called.
fn api_key(cfg: &BackendConfig) -> Option<String> {
    cfg.api_key_env
        .as_deref()
        .and_then(|var| std::env::var(var).ok())
        .filter(|k| !k.is_empty())
}

pub fn build(cfg: &BackendConfig, http: &reqwest::Client) -> Arc<dyn Backend> {
    let meta = Meta::from_config(cfg);
    match cfg.kind {
        BackendKind::Openai => Arc::new(openai::OpenAiCompatible::new(
            meta,
            cfg.base_url
                .clone()
                .unwrap_or_else(|| "https://api.openai.com/v1".into()),
            api_key(cfg),
            http.clone(),
        )),
        BackendKind::Groq => Arc::new(openai::OpenAiCompatible::new(
            meta,
            cfg.base_url
                .clone()
                .unwrap_or_else(|| "https://api.groq.com/openai/v1".into()),
            api_key(cfg),
            http.clone(),
        )),
        BackendKind::Anthropic => Arc::new(anthropic::Anthropic::new(
            meta,
            cfg.base_url
                .clone()
                .unwrap_or_else(|| "https://api.anthropic.com".into()),
            api_key(cfg),
            http.clone(),
        )),
        BackendKind::Ollama => Arc::new(ollama::Ollama::new(
            meta,
            cfg.base_url
                .clone()
                .unwrap_or_else(|| "http://localhost:11434".into()),
            http.clone(),
        )),
        BackendKind::Mock => Arc::new(mock::MockBackend::from_config(
            meta,
            cfg.mock.clone().unwrap_or_default(),
        )),
    }
}
