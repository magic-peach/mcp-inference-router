//! MCP tool surface.

use std::sync::Arc;

use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{ServerCapabilities, ServerConfig};
use rmcp::{Json, ServerHandler, tool, tool_handler, tool_router};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::router::{BackendStatus, MetricsReport, RouteOutcome, RouteRequest, Router};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct RouteCompletionParams {
    /// The prompt to complete.
    pub prompt: String,
    /// Task category used for policy routing, e.g. "code", "chat",
    /// "summarize". Unknown or missing values use the `default` policy.
    #[serde(default)]
    pub task_type: Option<String>,
    /// Hard limit on estimated cost for this request, in USD.
    #[serde(default)]
    pub max_cost: Option<f64>,
    /// Hard limit on a backend's p95 latency; also caps each call's timeout.
    #[serde(default)]
    pub max_latency_ms: Option<u64>,
    /// Maximum output tokens (defaults to server.default_max_tokens).
    #[serde(default)]
    pub max_tokens: Option<u32>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ListBackendsResult {
    pub backends: Vec<BackendStatus>,
}

#[derive(Clone)]
pub struct InferenceRouterServer {
    router: Arc<Router>,
    tool_router: ToolRouter<Self>,
}

impl InferenceRouterServer {
    pub fn new(router: Arc<Router>) -> Self {
        Self {
            router,
            tool_router: Self::tool_router(),
        }
    }
}

#[tool_router]
impl InferenceRouterServer {
    #[tool(
        description = "Complete a prompt on the best available LLM backend. Picks by cost, p95 latency and error rate within the task_type policy, retries transient failures and falls back to the next backend. Returns the response, chosen backend, cost and latency."
    )]
    async fn route_completion(
        &self,
        Parameters(p): Parameters<RouteCompletionParams>,
    ) -> Result<Json<RouteOutcome>, String> {
        self.router
            .route(RouteRequest {
                prompt: p.prompt,
                task_type: p.task_type,
                max_cost_usd: p.max_cost,
                max_latency_ms: p.max_latency_ms,
                max_tokens: p.max_tokens,
            })
            .await
            .map(Json)
            .map_err(|e| e.to_string())
    }

    #[tool(
        description = "List configured backends with health, circuit breaker state and current routing score (lower is better)."
    )]
    async fn list_backends(&self) -> Json<ListBackendsResult> {
        Json(ListBackendsResult {
            backends: self.router.list_backends(),
        })
    }

    #[tool(
        description = "Per-backend p50/p95 latency, error rate, token counts and spend, plus today's spend against the daily budget."
    )]
    async fn get_metrics(&self) -> Json<MetricsReport> {
        Json(self.router.get_metrics())
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for InferenceRouterServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_instructions(
            "Routes LLM completions across OpenAI, Anthropic, Groq and Ollama. \
             Use route_completion to run a prompt; list_backends and get_metrics \
             to inspect routing state.",
        )
    }
}
