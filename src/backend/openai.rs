//! OpenAI Chat Completions. Groq exposes the same API, so both use this type
//! with a different base URL.

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::json;

use super::{Backend, BackendError, CompletionRequest, CompletionResponse, Meta};

pub struct OpenAiCompatible {
    meta: Meta,
    base_url: String,
    api_key: Option<String>,
    http: reqwest::Client,
}

impl OpenAiCompatible {
    pub(crate) fn new(
        meta: Meta,
        base_url: String,
        api_key: Option<String>,
        http: reqwest::Client,
    ) -> Self {
        Self {
            meta,
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key,
            http,
        }
    }
}

#[derive(Deserialize)]
struct ChatResponse {
    choices: Vec<Choice>,
    #[serde(default)]
    usage: Option<Usage>,
}

#[derive(Deserialize)]
struct Choice {
    message: Message,
    #[serde(default)]
    finish_reason: Option<String>,
}

#[derive(Deserialize)]
struct Message {
    #[serde(default)]
    content: Option<String>,
}

#[derive(Deserialize)]
struct Usage {
    prompt_tokens: u32,
    completion_tokens: u32,
}

#[async_trait]
impl Backend for OpenAiCompatible {
    fn name(&self) -> &str {
        &self.meta.name
    }
    fn tier(&self) -> &str {
        &self.meta.tier
    }
    fn model(&self) -> &str {
        &self.meta.model
    }
    fn pricing(&self) -> (f64, f64) {
        self.meta.pricing
    }
    fn is_configured(&self) -> bool {
        self.api_key.is_some()
    }

    async fn complete(&self, req: &CompletionRequest) -> Result<CompletionResponse, BackendError> {
        let key = self.api_key.as_deref().ok_or_else(|| {
            BackendError::Permanent(format!("{}: API key not set", self.meta.name))
        })?;

        let resp = self
            .http
            .post(format!("{}/chat/completions", self.base_url))
            .bearer_auth(key)
            .timeout(req.timeout)
            .json(&json!({
                "model": self.meta.model,
                "messages": [{"role": "user", "content": req.prompt}],
                "max_completion_tokens": req.max_tokens,
            }))
            .send()
            .await
            .map_err(BackendError::from_reqwest)?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(BackendError::from_status(status, body));
        }
        let body: ChatResponse = resp.json().await.map_err(BackendError::from_reqwest)?;
        let choice = body
            .choices
            .into_iter()
            .next()
            .ok_or_else(|| BackendError::Transient("empty choices".into()))?;
        let text = choice.message.content.unwrap_or_default();
        if text.trim().is_empty() {
            // Reasoning models (e.g. gpt-oss) can spend the whole
            // max_tokens on hidden reasoning and return no answer, with
            // finish_reason "length". Retrying the same request here gives the
            // same result, so fall back to the next backend instead of returning
            // (and caching) an empty completion.
            return Err(BackendError::Permanent(format!(
                "{}: empty completion (finish_reason: {}); max_tokens may be too small for a reasoning model",
                self.meta.name,
                choice.finish_reason.as_deref().unwrap_or("unknown")
            )));
        }
        let (input_tokens, output_tokens) = body
            .usage
            .map(|u| (u.prompt_tokens, u.completion_tokens))
            .unwrap_or_default();
        Ok(CompletionResponse {
            text,
            input_tokens,
            output_tokens,
        })
    }
}
