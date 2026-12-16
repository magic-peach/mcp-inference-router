//! MCP surface: tools, resources and prompts.
//!
//! | Kind | Name | |
//! |---|---|---|
//! | tools | `route_completion`, `route_batch`, `explain_route`, `list_backends`, `get_metrics`, `tenant_usage` | annotated with read-only / idempotent / open-world hints |
//! | resources | `router://backends`, `router://metrics`, `router://decisions/latest` | JSON; subscribable |
//! | resource templates | `router://tenants/{tenant}`, `router://decisions/{request_id}` | JSON |
//! | prompts | `extract_job_fields` | the job-posting extraction messages plus the schema to route them with |

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use rmcp::handler::server::router::prompt::PromptRouter;
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{
    GetPromptResult, ListResourceTemplatesResult, ListResourcesResult, PaginatedRequestParams,
    PromptMessage, ReadResourceRequestParams, ReadResourceResponse, ReadResourceResult, Resource,
    ResourceContents, ResourceTemplate, ResourceUpdatedNotificationParam, Role, ServerCapabilities,
    ServerConfig, SubscribeRequestParams, UnsubscribeRequestParams,
};
use rmcp::service::RequestContext;
use rmcp::{
    ErrorData, Json, Peer, RoleServer, ServerHandler, prompt, prompt_handler, prompt_router, tool,
    tool_handler, tool_router,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast::error::RecvError;

use crate::events::RouteEvent;
use crate::job_schema;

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

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct ExtractJobFieldsArgs {
    /// The job posting, as text.
    pub posting_text: String,
    /// Where the posting came from, kept with the extraction.
    #[serde(default)]
    pub source_url: Option<String>,
}

pub const URI_BACKENDS: &str = "router://backends";
pub const URI_METRICS: &str = "router://metrics";
pub const URI_LATEST_DECISION: &str = "router://decisions/latest";
const TENANT_PREFIX: &str = "router://tenants/";
const DECISION_PREFIX: &str = "router://decisions/";
/// Resources a client can subscribe to, and what changes them.
const SUBSCRIBABLE: [&str; 3] = [URI_BACKENDS, URI_METRICS, URI_LATEST_DECISION];

#[derive(Clone)]
pub struct InferenceRouterServer {
    router: Arc<Router>,
    tool_router: ToolRouter<Self>,
    prompt_router: PromptRouter<Self>,
    /// URIs the client subscribed to (`resources/subscribe`).
    subscriptions: Arc<Mutex<HashSet<String>>>,
    /// Set once the task that turns router events into
    /// `notifications/resources/updated` is running.
    notifier_started: Arc<AtomicBool>,
}

impl InferenceRouterServer {
    pub fn new(router: Arc<Router>) -> Self {
        Self {
            router,
            tool_router: Self::tool_router(),
            prompt_router: Self::prompt_router(),
            subscriptions: Arc::new(Mutex::new(HashSet::new())),
            notifier_started: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Starts (once) a task that watches routing events and tells the
    /// client which subscribed resources changed: a breaker transition
    /// changes `router://backends`; every finished request changes
    /// `router://metrics` and `router://decisions/latest`. It stops when
    /// the client goes away.
    fn start_notifier(&self, peer: Peer<RoleServer>) {
        if self.notifier_started.swap(true, Ordering::SeqCst) {
            return;
        }
        let mut rx = self.router.events().subscribe();
        let subs = self.subscriptions.clone();
        tokio::spawn(async move {
            loop {
                let changed: &[&str] = match rx.recv().await {
                    Ok(RouteEvent::Breaker { .. }) => &[URI_BACKENDS],
                    Ok(RouteEvent::Routed { .. } | RouteEvent::Failed { .. }) => {
                        &[URI_METRICS, URI_LATEST_DECISION]
                    }
                    Ok(RouteEvent::CacheHit { .. }) => &[URI_METRICS, URI_LATEST_DECISION],
                    Ok(_) | Err(RecvError::Lagged(_)) => continue,
                    Err(RecvError::Closed) => return,
                };
                let wanted: Vec<&str> = {
                    let subs = subs.lock().unwrap();
                    changed
                        .iter()
                        .copied()
                        .filter(|u| subs.contains(*u))
                        .collect()
                };
                for uri in wanted {
                    let note = ResourceUpdatedNotificationParam::new(uri);
                    if peer.notify_resource_updated(note).await.is_err() {
                        return; // client disconnected
                    }
                }
            }
        });
    }

    async fn read_json(&self, uri: &str) -> Result<serde_json::Value, ErrorData> {
        let not_found = || {
            ErrorData::resource_not_found(
                format!("no such resource: {uri}"),
                Some(serde_json::json!({ "uri": uri })),
            )
        };
        let value = match uri {
            URI_BACKENDS => serde_json::to_value(ListBackendsResult {
                backends: self.router.list_backends(),
            }),
            URI_METRICS => serde_json::to_value(self.router.get_metrics()),
            URI_LATEST_DECISION => {
                return self.router.latest_decision().await.ok_or_else(|| {
                    ErrorData::resource_not_found(
                        "no requests routed yet",
                        Some(serde_json::json!({ "uri": uri })),
                    )
                });
            }
            _ => {
                if let Some(t) = uri.strip_prefix(TENANT_PREFIX) {
                    let usage = self.router.tenant(t).ok_or_else(not_found)?;
                    serde_json::to_value(usage)
                } else if let Some(id) = uri.strip_prefix(DECISION_PREFIX) {
                    let id: u64 = id.parse().map_err(|_| not_found())?;
                    return self.router.decision(id).await.ok_or_else(not_found);
                } else {
                    return Err(not_found());
                }
            }
        };
        value.map_err(|e| ErrorData::internal_error(e.to_string(), None))
    }
}

#[prompt_router]
impl InferenceRouterServer {
    /// Job-posting extraction: the user message to send, plus (in `_meta`)
    /// the JSON Schema to pass to route_completion as `response_schema`.
    #[prompt(
        name = "extract_job_fields",
        description = "Extract a job posting's fields: title, employment type, stipend and post-conversion pay (separately, INR per month), work mode and locations. Returns the extraction message plus the response_schema to call route_completion with."
    )]
    async fn extract_job_fields(
        &self,
        Parameters(args): Parameters<ExtractJobFieldsArgs>,
    ) -> Result<GetPromptResult, ErrorData> {
        let schema = job_schema::job_schema();
        let instructions =
            job_schema::extraction_instructions(&args.posting_text, args.source_url.as_deref());
        let call = format!(
            "{instructions}\n\nRoute this with the route_completion tool, task_type \"extract\", \
             and this response_schema:\n{}",
            serde_json::to_string_pretty(&schema).unwrap_or_default()
        );
        let mut meta = rmcp::model::MetaObject::new();
        meta.insert("response_schema".into(), schema);
        meta.insert("task_type".into(), "extract".into());
        let mut result = GetPromptResult::new(vec![PromptMessage::new_text(Role::User, call)])
            .with_description("Extract job-posting fields with a validated schema");
        result.meta = Some(meta);
        Ok(result)
    }
}

#[tool_router]
impl InferenceRouterServer {
    #[tool(
        description = "Complete a prompt on the best available LLM backend. Picks by cost, p95 latency and error rate within the task_type policy, retries transient failures and falls back to the next backend. Returns the response, chosen backend, cost and latency.",
        annotations(
            title = "Route a completion",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = true
        )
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
        description = "Dry run of route_completion: shows the order backends would be tried in, with scores, and why every other backend was excluded (policy, breaker, limits, budget). Calls no backend.",
        annotations(
            title = "Explain a route (dry run)",
            read_only_hint = true,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn explain_route(
        &self,
        Parameters(p): Parameters<RouteCompletionParams>,
    ) -> Json<Explanation> {
        Json(self.router.explain(&p.into()))
    }

    #[tool(
        description = "Run many completions with bounded concurrency, e.g. extracting fields from a batch of job postings. Results keep input order; a failed item doesn't stop the batch. Returns per-item results plus total cost, failovers and requests per backend.",
        annotations(
            title = "Route a batch",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = true
        )
    )]
    async fn route_batch(&self, Parameters(p): Parameters<RouteBatchParams>) -> Json<BatchReport> {
        let (reqs, concurrency) = p.into_requests();
        Json(self.router.route_batch(reqs, concurrency).await)
    }

    #[tool(
        description = "Spend, requests, cache hits and failovers per tenant (the `tenant` field on requests), most expensive first. Answers 'what does one candidate cost us per day?'.",
        annotations(
            title = "Cost per tenant",
            read_only_hint = true,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn tenant_usage(&self) -> Json<TenantUsageResult> {
        Json(TenantUsageResult {
            tenants: self.router.tenants(),
        })
    }

    #[tool(
        description = "List configured backends with health, circuit breaker state and current routing score (lower is better).",
        annotations(
            title = "List backends",
            read_only_hint = true,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn list_backends(&self) -> Json<ListBackendsResult> {
        Json(ListBackendsResult {
            backends: self.router.list_backends(),
        })
    }

    #[tool(
        description = "Per-backend p50/p95 latency, error rate, token counts and spend, plus today's spend against the daily budget.",
        annotations(
            title = "Router metrics",
            read_only_hint = true,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn get_metrics(&self) -> Json<MetricsReport> {
        Json(self.router.get_metrics())
    }
}

#[tool_handler(router = self.tool_router)]
#[prompt_handler(router = self.prompt_router)]
impl ServerHandler for InferenceRouterServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_prompts()
                .enable_resources()
                .enable_resources_subscribe()
                .enable_tools()
                .build(),
        )
        .with_instructions(
            "Routes LLM completions across OpenAI, Anthropic, Groq and Ollama. \
             Use route_completion to run a prompt (optionally with a response_schema \
             for validated JSON), route_batch for many prompts, explain_route for a \
             dry run, and list_backends, get_metrics and tenant_usage to inspect state. \
             Every response has a request_id; read router://decisions/{request_id} \
             (or router://decisions/latest) for why it was routed the way it was. \
             The extract_job_fields prompt sets up a job-posting extraction.",
        )
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        let json = |uri: &str, name: &str, title: &str, description: &str| {
            Resource::new(uri, name)
                .with_title(title)
                .with_description(description)
                .with_mime_type("application/json")
        };
        Ok(ListResourcesResult::with_all_items(vec![
            json(
                URI_BACKENDS,
                "backends",
                "Backends",
                "Every backend's health, circuit state and routing score. Updated when a breaker changes state.",
            ),
            json(
                URI_METRICS,
                "metrics",
                "Metrics",
                "Per-backend latency, error rate and spend; today's spend against the budget; cache hits, failovers, invalid outputs and repairs.",
            ),
            json(
                URI_LATEST_DECISION,
                "latest-decision",
                "Latest routing decision",
                "Why the most recent request went where it did: ranking, exclusions with reasons, attempts and cost.",
            ),
        ]))
    }

    async fn list_resource_templates(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourceTemplatesResult, ErrorData> {
        let json = |uri: &str, name: &str, title: &str, description: &str| {
            ResourceTemplate::new(uri, name)
                .with_title(title)
                .with_description(description)
                .with_mime_type("application/json")
        };
        Ok(ListResourceTemplatesResult::with_all_items(vec![
            json(
                "router://decisions/{request_id}",
                "decision",
                "Routing decision",
                "The stored explanation of a past request (the request_id from route_completion): ranking, exclusions with reasons, attempts and cost.",
            ),
            json(
                "router://tenants/{tenant}",
                "tenant",
                "Tenant usage",
                "Spend, requests, cache hits and failovers for one tenant.",
            ),
        ]))
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        let value = self.read_json(&request.uri).await?;
        let text = serde_json::to_string_pretty(&value)
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        Ok(ReadResourceResult::new(vec![
            ResourceContents::text(text, request.uri).with_mime_type("application/json"),
        ])
        .into())
    }

    // Legacy subscriptions (protocol up to 2025-11-25). Protocol 2026-07-28
    // replaces them with subscriptions/listen; see DESIGN.md §7.
    #[allow(deprecated)]
    async fn subscribe(
        &self,
        request: SubscribeRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<(), ErrorData> {
        if !SUBSCRIBABLE.contains(&request.uri.as_str()) {
            return Err(ErrorData::invalid_params(
                format!(
                    "{} can't be subscribed to; subscribable: {}",
                    request.uri,
                    SUBSCRIBABLE.join(", ")
                ),
                None,
            ));
        }
        self.subscriptions.lock().unwrap().insert(request.uri);
        self.start_notifier(context.peer);
        Ok(())
    }

    #[allow(deprecated)]
    async fn unsubscribe(
        &self,
        request: UnsubscribeRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<(), ErrorData> {
        self.subscriptions.lock().unwrap().remove(&request.uri);
        Ok(())
    }
}
