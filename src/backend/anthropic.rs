//! Anthropic Messages API.

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::json;

use super::{Backend, BackendError, CompletionRequest, CompletionResponse, Meta};

const API_VERSION: &str = "2023-06-01";

pub struct Anthropic {
    meta: Meta,
    base_url: String,
    api_key: Option<String>,
    http: reqwest::Client,
}

impl Anthropic {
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
struct MessagesResponse {
    content: Vec<Block>,
    usage: Usage,
}

#[derive(Deserialize)]
struct Block {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    text: Option<String>,
}

#[derive(Deserialize)]
struct Usage {
    input_tokens: u32,
    output_tokens: u32,
}

#[async_trait]
impl Backend for Anthropic {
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
            .post(format!("{}/v1/messages", self.base_url))
            .header("x-api-key", key)
            .header("anthropic-version", API_VERSION)
            .timeout(req.timeout)
            .json(&json!({
                "model": self.meta.model,
                "max_tokens": req.max_tokens,
                "messages": [{"role": "user", "content": req.prompt}],
            }))
            .send()
            .await
            .map_err(BackendError::from_reqwest)?;

        let status = resp.status();
        // 529 = overloaded; from_status treats it as a 5xx (transient).
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(BackendError::from_status(status, body));
        }
        let body: MessagesResponse = resp.json().await.map_err(BackendError::from_reqwest)?;
        let text: String = body
            .content
            .into_iter()
            .filter(|b| b.kind == "text")
            .filter_map(|b| b.text)
            .collect();
        Ok(CompletionResponse {
            text,
            input_tokens: body.usage.input_tokens,
            output_tokens: body.usage.output_tokens,
        })
    }
}
