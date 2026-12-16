//! MCP tool surface.

use std::sync::Arc;

use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{ServerCapabilities, ServerConfig};
use rmcp::{Json, ServerHandler, tool, tool_handler, tool_router};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::router::{
    BackendStatus, BatchReport, Explanation, MetricsReport, RouteOutcome, RouteRequest, Router,
    TenantUsage,
};

#[derive(Debug, Clone, Deserialize, JsonSchema)]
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
    /// Who to attribute the spend to, e.g. a candidate or job id. Shows up
    /// in `tenant_usage` and is checked against `budget.per_tenant_daily_usd`.
    #[serde(default)]
    pub tenant: Option<String>,
    /// JSON Schema the reply must match. The router asks for JSON, validates
    /// the reply, and fails over to the next backend if it doesn't match.
    /// The validated value is returned as `parsed`.
    #[serde(default)]
    pub response_schema: Option<serde_json::Value>,
}

impl From<RouteCompletionParams> for RouteRequest {
    fn from(p: RouteCompletionParams) -> Self {
        RouteRequest {
            prompt: p.prompt,
            task_type: p.task_type,
            max_cost_usd: p.max_cost,
            max_latency_ms: p.max_latency_ms,
            max_tokens: p.max_tokens,
            tenant: p.tenant,
            response_schema: p.response_schema,
        }
    }
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct RouteBatchParams {
    /// Requests to run. Each item takes the same fields as route_completion;
    /// fields left out fall back to `defaults`.
    pub items: Vec<BatchItem>,
    /// Shared settings applied to every item that doesn't set its own.
    #[serde(default)]
    pub defaults: Option<BatchDefaults>,
    /// Requests in flight at once (1-32, default 4).
    #[serde(default)]
    pub concurrency: Option<usize>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct BatchItem {
    pub prompt: String,
    #[serde(default)]
    pub task_type: Option<String>,
    #[serde(default)]
    pub tenant: Option<String>,
    #[serde(default)]
    pub max_cost: Option<f64>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct BatchDefaults {
    #[serde(default)]
    pub task_type: Option<String>,
    #[serde(default)]
    pub tenant: Option<String>,
    #[serde(default)]
    pub max_cost: Option<f64>,
    #[serde(default)]
    pub max_latency_ms: Option<u64>,
    #[serde(default)]
    pub max_tokens: Option<u32>,
    #[serde(default)]
    pub response_schema: Option<serde_json::Value>,
}

impl RouteBatchParams {
    pub fn into_requests(self) -> (Vec<RouteRequest>, usize) {
        let d = self.defaults.unwrap_or_default();
        let reqs = self
            .items
            .into_iter()
            .map(|i| RouteRequest {
                prompt: i.prompt,
                task_type: i.task_type.or_else(|| d.task_type.clone()),
                tenant: i.tenant.or_else(|| d.tenant.clone()),
                max_cost_usd: i.max_cost.or(d.max_cost),
                max_latency_ms: d.max_latency_ms,
                max_tokens: d.max_tokens,
                response_schema: d.response_schema.clone(),
            })
            .collect();
        (reqs, self.concurrency.unwrap_or(4))
    }
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct TenantUsageResult {
    pub tenants: Vec<TenantUsage>,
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
            .route(p.into())
            .await
            .map(Json)
            .map_err(|e| e.to_string())
    }

    #[tool(
        description = "Dry run of route_completion: shows the order backends would be tried in, with scores, and why every other backend was excluded (policy, breaker, limits, budget). Calls no backend."
    )]
    async fn explain_route(
        &self,
        Parameters(p): Parameters<RouteCompletionParams>,
    ) -> Json<Explanation> {
        Json(self.router.explain(&p.into()))
    }

    #[tool(
        description = "Run many completions with bounded concurrency, e.g. extracting fields from a batch of job postings. Results keep input order; a failed item doesn't stop the batch. Returns per-item results plus total cost, failovers and requests per backend."
    )]
    async fn route_batch(&self, Parameters(p): Parameters<RouteBatchParams>) -> Json<BatchReport> {
        let (reqs, concurrency) = p.into_requests();
        Json(self.router.route_batch(reqs, concurrency).await)
    }

    #[tool(
        description = "Spend, requests, cache hits and failovers per tenant (the `tenant` field on requests), most expensive first. Answers 'what does one candidate cost us per day?'."
    )]
    async fn tenant_usage(&self) -> Json<TenantUsageResult> {
        Json(TenantUsageResult {
            tenants: self.router.tenants(),
        })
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
             Use route_completion to run a prompt (optionally with a response_schema \
             for validated JSON), route_batch for many prompts, explain_route for a \
             dry run, and list_backends, get_metrics and tenant_usage to inspect state.",
        )
    }
}
