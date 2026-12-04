//! Local Ollama server (`/api/chat`, non-streaming).

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::json;

use super::{Backend, BackendError, CompletionRequest, CompletionResponse, Meta};

pub struct Ollama {
    meta: Meta,
    base_url: String,
    http: reqwest::Client,
}

impl Ollama {
    pub(crate) fn new(meta: Meta, base_url: String, http: reqwest::Client) -> Self {
        Self {
            meta,
            base_url: base_url.trim_end_matches('/').to_string(),
            http,
        }
    }
}

#[derive(Deserialize)]
struct ChatResponse {
    message: Message,
    #[serde(default)]
    prompt_eval_count: u32,
    #[serde(default)]
    eval_count: u32,
}

#[derive(Deserialize)]
struct Message {
    content: String,
}

#[async_trait]
impl Backend for Ollama {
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

    async fn complete(&self, req: &CompletionRequest) -> Result<CompletionResponse, BackendError> {
        let resp = self
            .http
            .post(format!("{}/api/chat", self.base_url))
            .timeout(req.timeout)
            .json(&json!({
                "model": self.meta.model,
                "messages": [{"role": "user", "content": req.prompt}],
                "stream": false,
                "options": {"num_predict": req.max_tokens},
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
        Ok(CompletionResponse {
            text: body.message.content,
            input_tokens: body.prompt_eval_count,
            output_tokens: body.eval_count,
        })
    }
}
