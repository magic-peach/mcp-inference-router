//! Request routing: candidate selection, scoring, retries, failover.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use dashmap::DashMap;
use serde::Serialize;
use tracing::{debug, info, warn};

use crate::backend::{self, Backend, BackendError, CompletionRequest, estimate_tokens};
use crate::breaker::{CircuitBreaker, CircuitState};
use crate::budget::Budget;
use crate::cache::{CachedCompletion, PromptCache};
use crate::config::{BackendConfig, OverBudget, RouterConfig};
use crate::events::{EventBus, Exclusion, RankedCandidate, RouteEvent};
use crate::metrics::{BackendStats, Sample, StatsSummary, Totals};
use crate::scoring::{self, Limits, Rejection, ScoreInputs};
use crate::store::{Store, StoreWriter};
use crate::structured;
use crate::telemetry::Telemetry;

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Clone, Default)]
pub struct RouteRequest {
    pub prompt: String,
    pub task_type: Option<String>,
    pub max_cost_usd: Option<f64>,
    pub max_latency_ms: Option<u64>,
    pub max_tokens: Option<u32>,
    /// Who the spend is attributed to (a candidate, a job, a customer).
    pub tenant: Option<String>,
    /// JSON Schema the reply must satisfy. Invalid replies fail over.
    pub response_schema: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct Attempt {
    pub backend: String,
    pub attempt: u32,
    pub ok: bool,
    pub latency_ms: f64,
    /// What this call cost. Invalid replies are billed too; transport
    /// failures cost nothing.
    pub cost_usd: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// "transport" or "invalid_output" when `ok` is false.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure: Option<String>,
    /// This call was a repair: the original prompt, the invalid reply and
    /// the validator's errors, sent back to the same backend.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub repair: bool,
    /// This invalid reply was fixed by the repair call that followed it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub repaired: bool,
}

/// What one backend call produced.
enum CallResult {
    Valid(backend::CompletionResponse, Option<serde_json::Value>),
    /// The backend answered, but the reply broke the `response_schema`.
    Invalid {
        resp: backend::CompletionResponse,
        errors: Vec<String>,
    },
    Failed(BackendError),
    /// The breaker did not admit the call.
    Refused,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct RouteOutcome {
    pub request_id: u64,
    pub response: String,
    /// The validated JSON reply, when a `response_schema` was given.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parsed: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    pub backend: String,
    pub model: String,
    pub tier: String,
    /// Everything this request cost: the answer plus any invalid replies
    /// and repairs before it (the sum of `attempts[].cost_usd`).
    pub cost_usd: f64,
    /// Wall-clock time for the whole route, including retries and failover.
    pub latency_ms: f64,
    pub input_tokens: u32,
    pub output_tokens: u32,
    pub cached: bool,
    /// The budget cap forced the request onto a downgrade tier.
    pub downgraded: bool,
    /// Backends abandoned before the one that answered.
    pub failovers: u32,
    pub attempts: Vec<Attempt>,
}

#[derive(Debug, thiserror::Error)]
pub enum RouteError {
    #[error("no backend satisfies the request: {}", .reasons.join("; "))]
    NoCandidates { reasons: Vec<String> },
    #[error("daily budget exhausted: spent ${spent:.4} of ${cap:.4}")]
    BudgetExceeded { spent: f64, cap: f64 },
    #[error("all candidate backends failed ({} attempts): {}", .attempts.len(), summarize(.attempts))]
    AllFailed { attempts: Vec<Attempt> },
    #[error("{0}")]
    InvalidSchema(String),
    #[error("tenant {tenant:?} daily budget exhausted: spent ${spent:.4} of ${cap:.4}")]
    TenantBudgetExceeded {
        tenant: String,
        spent: f64,
        cap: f64,
    },
}

fn summarize(attempts: &[Attempt]) -> String {
    attempts
        .iter()
        .map(|a| {
            format!(
                "{}#{}: {}",
                a.backend,
                a.attempt,
                a.error.as_deref().unwrap_or("ok")
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct BackendStatus {
    pub name: String,
    pub model: String,
    pub tier: String,
    pub enabled: bool,
    /// False when setup is missing, e.g. the API key env var is unset.
    pub configured: bool,
    /// Enabled, configured, breaker not open, and window error rate under 50%.
    pub healthy: bool,
    pub circuit_state: CircuitState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub circuit_retry_in_ms: Option<u64>,
    /// Score for a reference request (~1000-char prompt, default max_tokens).
    pub score: f64,
    pub score_inputs: ScoreInputs,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct BackendMetrics {
    pub name: String,
    #[serde(flatten)]
    pub window: StatsSummary,
    pub totals: Totals,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct MetricsReport {
    pub backends: Vec<BackendMetrics>,
    pub spend_today_usd: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub daily_budget_usd: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub budget_remaining_usd: Option<f64>,
    /// Counters below are for this process only.
    pub routed_requests: u64,
    pub cache_hits: u64,
    pub failovers: u64,
    pub cache_entries: usize,
    /// Replies rejected by a response_schema (this process).
    pub invalid_outputs: u64,
    /// Repair calls made for invalid replies, and how many of them came
    /// back valid (this process).
    pub repairs: u64,
    pub repairs_succeeded: u64,
}

/// What a route *would* do, without calling anything.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct Explanation {
    pub task_type: Option<String>,
    /// Tiers the task_type policy allows (`None` = all).
    pub allowed_tiers: Option<Vec<String>>,
    pub cache_hit: bool,
    /// The order backends would be tried in, best first.
    pub ranked: Vec<RankedCandidate>,
    /// Every backend left out, with the reason.
    pub excluded: Vec<Exclusion>,
    /// Set when the request would be rejected outright.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct TenantUsage {
    pub tenant: String,
    pub requests: u64,
    pub cache_hits: u64,
    pub failovers: u64,
    pub spend_usd: f64,
    pub spend_today_usd: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub daily_budget_usd: Option<f64>,
    /// Mean cost of the requests that reached a backend or the cache.
    pub avg_cost_usd: f64,
}

struct TenantState {
    requests: u64,
    cache_hits: u64,
    failovers: u64,
    spend_usd: f64,
    today: Budget,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct BatchItemResult {
    pub index: usize,
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outcome: Option<RouteOutcome>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct BatchReport {
    pub results: Vec<BatchItemResult>,
    pub succeeded: usize,
    pub failed: usize,
    pub cache_hits: usize,
    pub failovers: u32,
    pub total_cost_usd: f64,
    pub elapsed_ms: f64,
    /// Requests served per backend.
    pub by_backend: std::collections::BTreeMap<String, usize>,
}

/// Candidates in try order, plus where budget fallbacks start and why the
/// rest were left out.
struct Selection {
    ranked: Vec<(usize, f64)>,
    fallback_start: usize,
    excluded: Vec<String>,
}

struct Slot {
    backend: Arc<dyn Backend>,
    cfg: BackendConfig,
}

pub struct Router {
    cfg: RouterConfig,
    slots: Vec<Slot>,
    stats: DashMap<String, BackendStats>,
    breakers: DashMap<String, CircuitBreaker>,
    cache: PromptCache,
    budget: Budget,
    writer: StoreWriter,
    telemetry: Arc<Telemetry>,
    routed: AtomicU64,
    cache_hits: AtomicU64,
    failovers: AtomicU64,
    invalid_outputs: AtomicU64,
    repairs: AtomicU64,
    repairs_succeeded: AtomicU64,
    next_id: AtomicU64,
    events: EventBus,
    tenants: DashMap<String, TenantState>,
    /// Read handle for stored decisions (writes go through `writer`).
    store: Store,
    /// The last few decisions as JSON, newest last, so a resource read right
    /// after a request doesn't wait on the SQLite writer.
    recent: std::sync::Mutex<std::collections::VecDeque<(u64, String)>>,
}

/// Decisions kept in memory; older ones are read back from SQLite.
const RECENT_DECISIONS: usize = 64;
/// Only this much of the prompt is stored with a decision. Prompts can hold
/// a candidate's personal data, and the explanation doesn't need them.
const PROMPT_PREVIEW_CHARS: usize = 120;

/// Prompt size used for the reference score in `list_backends`.
const REFERENCE_PROMPT_TOKENS: u32 = 250;

impl Router {
    /// Builds real backends from config and opens the configured database.
    pub async fn from_config(cfg: RouterConfig, telemetry: Arc<Telemetry>) -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .user_agent(concat!("mcp-inference-router/", env!("CARGO_PKG_VERSION")))
            .build()?;
        let backends = cfg
            .backends
            .iter()
            .map(|b| backend::build(b, &http))
            .collect();
        let store = Store::open(&cfg.server.db_path).await?;
        Self::with_backends(cfg, backends, store, telemetry).await
    }

    /// Builds a router over the given backends. Each backend is matched to
    /// its `[[backends]]` entry by name for tier limits, timeout and latency
    /// prior; unmatched backends get defaults.
    pub async fn with_backends(
        cfg: RouterConfig,
        backends: Vec<Arc<dyn Backend>>,
        store: Store,
        telemetry: Arc<Telemetry>,
    ) -> anyhow::Result<Self> {
        let now = now_ms();
        let snap = store.load(cfg.server.metrics_window, now).await?;
        let by_name: HashMap<&str, &BackendConfig> =
            cfg.backends.iter().map(|b| (b.name.as_str(), b)).collect();

        let stats = DashMap::new();
        let breakers = DashMap::new();
        let mut slots = Vec::with_capacity(backends.len());
        for backend in backends {
            let name = backend.name().to_string();
            let bcfg = by_name
                .get(name.as_str())
                .map(|c| (*c).clone())
                .unwrap_or_else(|| default_backend_config(backend.as_ref()));

            let mut st = BackendStats::new(cfg.server.metrics_window);
            for s in snap.windows.get(&name).into_iter().flatten() {
                st.push_window(*s);
            }
            if let Some(t) = snap.totals.get(&name) {
                st.totals = *t;
            }
            stats.insert(name.clone(), st);

            let br = match snap.breakers.get(&name) {
                Some(s) => CircuitBreaker::restore(cfg.breaker, *s),
                None => CircuitBreaker::new(cfg.breaker),
            };
            telemetry.set_breaker(&name, br.state(now));
            breakers.insert(name.clone(), br);
            slots.push(Slot { backend, cfg: bcfg });
        }
        info!(
            backends = slots.len(),
            restored_breakers = snap.breakers.len(),
            spend_today_usd = snap.spend_today_usd,
            "router state loaded"
        );
        telemetry.set_spend_today(snap.spend_today_usd);
        // Request ids name stored decisions (router://decisions/{id}), so a
        // restarted process must not hand out ids that are already taken.
        let first_id = store.max_request_id().await? + 1;

        Ok(Self {
            cache: PromptCache::new(cfg.cache),
            budget: Budget::new(cfg.budget.daily_usd, snap.spend_today_usd, now),
            writer: store.clone().spawn_writer(),
            store,
            recent: std::sync::Mutex::new(std::collections::VecDeque::new()),
            cfg,
            slots,
            stats,
            breakers,
            telemetry,
            routed: AtomicU64::new(0),
            cache_hits: AtomicU64::new(0),
            failovers: AtomicU64::new(0),
            invalid_outputs: AtomicU64::new(0),
            repairs: AtomicU64::new(0),
            repairs_succeeded: AtomicU64::new(0),
            next_id: AtomicU64::new(first_id),
            events: EventBus::new(),
            tenants: DashMap::new(),
        })
    }

    pub fn config(&self) -> &RouterConfig {
        &self.cfg
    }

    /// Live routing events, for the console.
    pub fn events(&self) -> &EventBus {
        &self.events
    }

    /// Waits for queued SQLite writes (used by tests and on shutdown).
    pub async fn flush(&self) {
        self.writer.flush().await;
    }

    #[tracing::instrument(skip_all, fields(task_type = req.task_type.as_deref().unwrap_or("-")))]
    pub async fn route(&self, req: RouteRequest) -> Result<RouteOutcome, RouteError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let ts_ms = now_ms();
        let head = DecisionHead {
            task_type: req.task_type.clone(),
            tenant: req.tenant.clone(),
            structured: req.response_schema.is_some(),
            prompt_preview: req.prompt.chars().take(PROMPT_PREVIEW_CHARS).collect(),
        };
        let mut trace = Trace::default();
        let result = self.route_inner(id, req, &mut trace).await;
        if let Err(e) = &result {
            self.events.publish(RouteEvent::Failed {
                id,
                ts_ms: now_ms(),
                error: e.to_string(),
            });
        }
        self.remember(Decision::new(id, ts_ms, head, trace, &result))
            .await;
        result
    }

    async fn route_inner(
        &self,
        id: u64,
        req: RouteRequest,
        trace: &mut Trace,
    ) -> Result<RouteOutcome, RouteError> {
        let started = Instant::now();
        let now = now_ms();
        self.routed.fetch_add(1, Ordering::Relaxed);
        let max_tokens = req.max_tokens.unwrap_or(self.cfg.server.default_max_tokens);
        let task_type = req.task_type.as_deref();
        trace.allowed_tiers = self.cfg.allowed_tiers(task_type).map(<[String]>::to_vec);
        if let Some(schema) = &req.response_schema {
            structured::check_schema(schema).map_err(RouteError::InvalidSchema)?;
        }
        self.events.publish(RouteEvent::Started {
            id,
            ts_ms: now,
            task_type: req.task_type.clone(),
            tenant: req.tenant.clone(),
            structured: req.response_schema.is_some(),
            prompt_preview: req.prompt.chars().take(120).collect(),
        });
        if let Some(t) = &req.tenant {
            self.check_tenant_budget(t, now)?;
        }

        let key = PromptCache::key_with_schema(
            task_type,
            max_tokens,
            &req.prompt,
            req.response_schema.as_ref(),
        );
        if let Some(hit) = self.cache.get(&key, now) {
            self.cache_hits.fetch_add(1, Ordering::Relaxed);
            self.telemetry.cache_hit();
            self.tenant_record(req.tenant.as_deref(), 0.0, true, 0, now);
            self.events.publish(RouteEvent::CacheHit {
                id,
                ts_ms: now,
                backend: hit.backend.clone(),
            });
            let parsed = req
                .response_schema
                .as_ref()
                .and_then(|s| structured::parse_reply(s, &hit.text).ok());
            let (model, tier) = self
                .slot(&hit.backend)
                .map(|s| (s.backend.model().to_string(), s.backend.tier().to_string()))
                .unwrap_or_default();
            info!(backend = %hit.backend, "cache hit");
            return Ok(RouteOutcome {
                request_id: id,
                response: hit.text,
                parsed,
                tenant: req.tenant.clone(),
                backend: hit.backend,
                model,
                tier,
                cost_usd: 0.0,
                latency_ms: elapsed_ms(started),
                input_tokens: hit.input_tokens,
                output_tokens: hit.output_tokens,
                cached: true,
                downgraded: false,
                failovers: 0,
                attempts: vec![],
            });
        }

        // Candidates at or after `fallback_start` are budget downgrades.
        let Selection {
            ranked,
            fallback_start,
            excluded,
        } = self.select(&req, max_tokens, now).map_err(|(e, reasons)| {
            trace.excluded = to_exclusions(&reasons);
            e
        })?;
        trace.ranked = self.describe_ranking(&req, max_tokens, &ranked, fallback_start);
        trace.excluded = to_exclusions(&excluded);
        debug!(candidates = ?ranked.iter().map(|(i, s)| (self.slots[*i].backend.name(), *s)).collect::<Vec<_>>(), "ranked");
        self.events.publish(RouteEvent::Ranked {
            id,
            ts_ms: now,
            candidates: trace.ranked.clone(),
            excluded: trace.excluded.clone(),
        });

        let mut attempts = Vec::new();
        for (pos, &(idx, score)) in ranked.iter().enumerate() {
            let slot = &self.slots[idx];
            match self
                .try_backend(id, slot, &req, max_tokens, &mut attempts)
                .await
            {
                Some((resp, parsed)) => {
                    let failovers = pos as u32;
                    let downgraded = pos >= fallback_start;
                    if downgraded {
                        self.telemetry.budget_downgraded();
                    }
                    if failovers > 0 {
                        self.failovers
                            .fetch_add(u64::from(failovers), Ordering::Relaxed);
                        self.telemetry.failovers(failovers);
                    }
                    let cost = slot.backend.cost_usd(resp.input_tokens, resp.output_tokens);
                    let done = now_ms();
                    self.budget.add(cost, done);
                    self.telemetry
                        .set_spend_today(self.budget.spent_today(done));
                    self.cache.put(
                        key,
                        CachedCompletion {
                            text: resp.text.clone(),
                            backend: slot.backend.name().to_string(),
                            input_tokens: resp.input_tokens,
                            output_tokens: resp.output_tokens,
                        },
                        done,
                    );
                    let latency_ms = elapsed_ms(started);
                    self.tenant_record(req.tenant.as_deref(), cost, false, failovers, done);
                    // The budget and tenant already hold the invalid replies'
                    // cost; report the whole bill to the caller.
                    let total_cost: f64 = attempts.iter().map(|a| a.cost_usd).sum();
                    self.events.publish(RouteEvent::Routed {
                        id,
                        ts_ms: done,
                        backend: slot.backend.name().to_string(),
                        cost_usd: total_cost,
                        latency_ms,
                        failovers,
                        downgraded,
                    });
                    info!(
                        backend = slot.backend.name(),
                        score,
                        cost_usd = total_cost,
                        latency_ms,
                        failovers,
                        downgraded,
                        "routed"
                    );
                    return Ok(RouteOutcome {
                        request_id: id,
                        response: resp.text,
                        parsed,
                        tenant: req.tenant.clone(),
                        backend: slot.backend.name().to_string(),
                        model: slot.backend.model().to_string(),
                        tier: slot.backend.tier().to_string(),
                        cost_usd: total_cost,
                        latency_ms,
                        input_tokens: resp.input_tokens,
                        output_tokens: resp.output_tokens,
                        cached: false,
                        downgraded,
                        failovers,
                        attempts,
                    });
                }
                None => {
                    if pos + 1 < ranked.len() {
                        warn!(
                            backend = slot.backend.name(),
                            "falling back to next backend"
                        );
                    }
                }
            }
        }
        warn!(attempts = attempts.len(), "all candidates failed");
        if let Some(t) = &req.tenant {
            self.tenant_record(Some(t), 0.0, false, 0, now_ms());
        }
        Err(RouteError::AllFailed { attempts })
    }

    /// Dry run: the order backends would be tried in and why each excluded
    /// one was left out. Calls no backend and changes no state.
    pub fn explain(&self, req: &RouteRequest) -> Explanation {
        let now = now_ms();
        let max_tokens = req.max_tokens.unwrap_or(self.cfg.server.default_max_tokens);
        let key = PromptCache::key_with_schema(
            req.task_type.as_deref(),
            max_tokens,
            &req.prompt,
            req.response_schema.as_ref(),
        );
        let base = Explanation {
            task_type: req.task_type.clone(),
            allowed_tiers: self
                .cfg
                .allowed_tiers(req.task_type.as_deref())
                .map(<[String]>::to_vec),
            cache_hit: self.cache.peek(&key, now),
            ranked: vec![],
            excluded: vec![],
            error: None,
        };
        match self.select_quiet(req, max_tokens, now) {
            Ok(sel) => Explanation {
                ranked: self.describe_ranking(req, max_tokens, &sel.ranked, sel.fallback_start),
                excluded: to_exclusions(&sel.excluded),
                ..base
            },
            Err((e, reasons)) => Explanation {
                excluded: to_exclusions(&reasons),
                error: Some(e.to_string()),
                ..base
            },
        }
    }

    /// Routes many requests with bounded concurrency. Results keep input
    /// order; one failure does not stop the batch.
    pub async fn route_batch(&self, reqs: Vec<RouteRequest>, concurrency: usize) -> BatchReport {
        use futures::StreamExt;
        let started = Instant::now();
        let results: Vec<BatchItemResult> = futures::stream::iter(reqs.into_iter().enumerate())
            .map(|(index, r)| async move {
                match self.route(r).await {
                    Ok(o) => BatchItemResult {
                        index,
                        ok: true,
                        outcome: Some(o),
                        error: None,
                    },
                    Err(e) => BatchItemResult {
                        index,
                        ok: false,
                        outcome: None,
                        error: Some(e.to_string()),
                    },
                }
            })
            .buffered(concurrency.clamp(1, 32))
            .collect()
            .await;
        let mut by_backend = std::collections::BTreeMap::new();
        let (mut cost, mut hits, mut fo) = (0.0, 0, 0);
        for o in results.iter().filter_map(|r| r.outcome.as_ref()) {
            *by_backend.entry(o.backend.clone()).or_insert(0) += 1;
            cost += o.cost_usd;
            hits += usize::from(o.cached);
            fo += o.failovers;
        }
        let succeeded = results.iter().filter(|r| r.ok).count();
        BatchReport {
            failed: results.len() - succeeded,
            succeeded,
            cache_hits: hits,
            failovers: fo,
            total_cost_usd: cost,
            elapsed_ms: elapsed_ms(started),
            by_backend,
            results,
        }
    }

    /// The stored explanation of a past request: what was ranked, what was
    /// left out and why, every attempt and the cost. Recent decisions come
    /// from memory; older ones (and those from before a restart) from SQLite.
    pub async fn decision(&self, request_id: u64) -> Option<serde_json::Value> {
        let hit = self
            .recent
            .lock()
            .unwrap()
            .iter()
            .find(|(id, _)| *id == request_id)
            .map(|(_, body)| body.clone());
        let body = match hit {
            Some(b) => b,
            None => self.store.decision(request_id).await.ok().flatten()?,
        };
        serde_json::from_str(&body).ok()
    }

    /// The most recent decision, or `None` before the first request.
    pub async fn latest_decision(&self) -> Option<serde_json::Value> {
        let hit = self.recent.lock().unwrap().back().map(|(_, b)| b.clone());
        let body = match hit {
            Some(b) => b,
            None => self.store.latest_decision().await.ok().flatten()?,
        };
        serde_json::from_str(&body).ok()
    }

    async fn remember(&self, d: Decision) {
        let Ok(body) = serde_json::to_string(&d) else {
            return;
        };
        {
            let mut recent = self.recent.lock().unwrap();
            recent.push_back((d.request_id, body.clone()));
            while recent.len() > RECENT_DECISIONS {
                recent.pop_front();
            }
        }
        self.writer
            .decision(d.request_id, d.ts_ms, body, self.cfg.server.decisions_keep)
            .await;
    }

    /// One tenant's usage, or `None` if it has made no requests.
    pub fn tenant(&self, tenant: &str) -> Option<TenantUsage> {
        self.tenants().into_iter().find(|t| t.tenant == tenant)
    }

    pub fn tenants(&self) -> Vec<TenantUsage> {
        let now = now_ms();
        let mut out: Vec<TenantUsage> = self
            .tenants
            .iter()
            .map(|e| {
                let t = e.value();
                let served = t.requests.max(1) as f64;
                TenantUsage {
                    tenant: e.key().clone(),
                    requests: t.requests,
                    cache_hits: t.cache_hits,
                    failovers: t.failovers,
                    spend_usd: t.spend_usd,
                    spend_today_usd: t.today.spent_today(now),
                    daily_budget_usd: t.today.cap(),
                    avg_cost_usd: t.spend_usd / served,
                }
            })
            .collect();
        out.sort_by(|a, b| b.spend_usd.total_cmp(&a.spend_usd));
        out
    }

    /// Changes a mock backend's behaviour at runtime (console chaos controls).
    pub fn set_chaos(&self, backend: &str, mode: &str) -> Result<(), String> {
        let behavior = crate::backend::mock::MockBehavior::parse(mode).ok_or_else(|| {
            format!(
                "unknown mode {mode:?}: use normal, down, reject, slow, garbage or garbage_once"
            )
        })?;
        let slot = self
            .slot(backend)
            .ok_or_else(|| format!("unknown backend {backend:?}"))?;
        let mock = slot
            .backend
            .as_mock()
            .ok_or_else(|| format!("{backend} is not a mock backend; chaos only works on mocks"))?;
        mock.set_behavior(behavior);
        warn!(backend, mode, "chaos mode set");
        self.events.publish(RouteEvent::Chaos {
            ts_ms: now_ms(),
            backend: backend.to_string(),
            mode: mode.to_string(),
        });
        Ok(())
    }

    /// Chaos mode of each mock backend (`None` for real backends).
    pub fn chaos_modes(&self) -> Vec<(String, Option<&'static str>)> {
        self.slots
            .iter()
            .map(|s| {
                (
                    s.backend.name().to_string(),
                    s.backend.as_mock().map(|m| m.behavior().as_str()),
                )
            })
            .collect()
    }

    fn check_tenant_budget(&self, tenant: &str, now: u64) -> Result<(), RouteError> {
        let cap = self.cfg.budget.per_tenant_daily_usd;
        if cap <= 0.0 {
            return Ok(());
        }
        if let Some(t) = self.tenants.get(tenant) {
            let spent = t.today.spent_today(now);
            if spent >= cap {
                return Err(RouteError::TenantBudgetExceeded {
                    tenant: tenant.to_string(),
                    spent,
                    cap,
                });
            }
        }
        Ok(())
    }

    fn tenant_record(
        &self,
        tenant: Option<&str>,
        cost: f64,
        cached: bool,
        failovers: u32,
        now: u64,
    ) {
        let Some(tenant) = tenant else { return };
        let mut t = self
            .tenants
            .entry(tenant.to_string())
            .or_insert_with(|| TenantState {
                requests: 0,
                cache_hits: 0,
                failovers: 0,
                spend_usd: 0.0,
                today: Budget::new(self.cfg.budget.per_tenant_daily_usd, 0.0, now),
            });
        t.requests += 1;
        t.cache_hits += u64::from(cached);
        t.failovers += u64::from(failovers);
        t.spend_usd += cost;
        t.today.add(cost, now);
    }

    fn describe_ranking(
        &self,
        req: &RouteRequest,
        max_tokens: u32,
        ranked: &[(usize, f64)],
        fallback_start: usize,
    ) -> Vec<RankedCandidate> {
        let est_in = estimate_tokens(&self.prompt_for(req));
        ranked
            .iter()
            .enumerate()
            .map(|(pos, &(i, score))| {
                let slot = &self.slots[i];
                let x = self.score_inputs(slot, est_in, max_tokens);
                RankedCandidate {
                    backend: slot.backend.name().to_string(),
                    tier: slot.backend.tier().to_string(),
                    score,
                    est_cost_usd: x.est_cost_usd,
                    p95_ms: x.p95_ms,
                    error_rate: x.error_rate,
                    budget_fallback: pos >= fallback_start,
                }
            })
            .collect()
    }

    /// The prompt actually sent: the caller's prompt plus the JSON
    /// instruction when a schema is set.
    fn prompt_for(&self, req: &RouteRequest) -> String {
        match &req.response_schema {
            Some(schema) => format!("{}{}", req.prompt, structured::instruction(schema)),
            None => req.prompt.clone(),
        }
    }

    /// Filters by policy tier, breaker, hard limits and budget, then ranks.
    /// Returns the ranking and the index where budget-downgrade fallbacks
    /// begin (0 when the whole request is downgraded).
    fn select(
        &self,
        req: &RouteRequest,
        max_tokens: u32,
        now: u64,
    ) -> Result<Selection, (RouteError, Vec<String>)> {
        match self.select_quiet(req, max_tokens, now) {
            Ok(sel) => {
                if sel.fallback_start == 0 && !sel.ranked.is_empty() {
                    info!("budget cap reached, downgrading");
                }
                Ok(sel)
            }
            Err((e, reasons)) => {
                if matches!(e, RouteError::BudgetExceeded { .. }) {
                    self.telemetry.budget_rejected();
                }
                Err((e, reasons))
            }
        }
    }

    /// Selection without side effects, so `explain` can share it. On error
    /// it also returns the exclusion reasons gathered so far.
    #[allow(clippy::type_complexity)]
    fn select_quiet(
        &self,
        req: &RouteRequest,
        max_tokens: u32,
        now: u64,
    ) -> Result<Selection, (RouteError, Vec<String>)> {
        let limits = Limits {
            max_cost_usd: req.max_cost_usd,
            max_latency_ms: req.max_latency_ms.map(|v| v as f64),
        };
        let est_in = estimate_tokens(&self.prompt_for(req));
        let allowed = self.cfg.allowed_tiers(req.task_type.as_deref());
        let mut reasons = Vec::new();

        // Everything that passes tier/breaker/limit checks, before budget.
        let eligible = |tiers: Option<&[String]>, reasons: &mut Vec<String>| {
            let mut out = Vec::new();
            for (i, slot) in self.slots.iter().enumerate() {
                let name = slot.backend.name();
                if !slot.cfg.enabled {
                    reasons.push(format!("{name}: disabled"));
                    continue;
                }
                if !slot.backend.is_configured() {
                    reasons.push(format!("{name}: not configured (API key not set)"));
                    continue;
                }
                if let Some(t) = tiers
                    && !t.iter().any(|t| t == slot.backend.tier())
                {
                    reasons.push(format!("{name}: tier {} not allowed", slot.backend.tier()));
                    continue;
                }
                if !self.breakers.get(name).is_some_and(|b| b.is_available(now)) {
                    reasons.push(format!("{name}: circuit open"));
                    continue;
                }
                let x = self.score_inputs(slot, est_in, max_tokens);
                match limits.check(&x) {
                    Err(Rejection::TooExpensive) => {
                        reasons.push(format!("{name}: est ${:.6} > max_cost", x.est_cost_usd));
                    }
                    Err(Rejection::TooSlow) => {
                        reasons.push(format!("{name}: p95 {:.0}ms > max_latency", x.p95_ms));
                    }
                    Ok(()) => out.push((i, x)),
                }
            }
            out
        };

        let candidates = eligible(allowed, &mut reasons);
        if candidates.is_empty() {
            return Err((
                RouteError::NoCandidates {
                    reasons: reasons.clone(),
                },
                reasons,
            ));
        }

        let affordable: Vec<_> = candidates
            .iter()
            .copied()
            .filter(|(_, x)| self.budget.affordable(x.est_cost_usd, now))
            .collect();
        let rank = |pool: &[(usize, ScoreInputs)]| -> Vec<(usize, f64)> {
            let inputs: Vec<ScoreInputs> = pool.iter().map(|(_, x)| *x).collect();
            scoring::rank(&self.cfg.scoring, &Limits::default(), &inputs)
                .into_iter()
                .map(|(j, s)| (pool[j].0, s))
                .collect()
        };
        let downgrade_pool = |reasons: &mut Vec<String>| -> Vec<(usize, ScoreInputs)> {
            eligible(Some(&self.cfg.budget.downgrade_tiers), reasons)
                .into_iter()
                .filter(|(_, x)| self.budget.affordable(x.est_cost_usd, now))
                .collect()
        };
        let downgrade_mode = self.cfg.budget.on_exceeded == OverBudget::Downgrade;

        if affordable.is_empty() {
            let cap = self.budget.cap().unwrap_or(0.0);
            let spent = self.budget.spent_today(now);
            let cheaper = if downgrade_mode {
                downgrade_pool(&mut reasons)
            } else {
                vec![]
            };
            for (i, x) in &candidates {
                reasons.push(format!(
                    "{}: est ${:.6} exceeds today's remaining budget",
                    self.slots[*i].backend.name(),
                    x.est_cost_usd
                ));
            }
            if cheaper.is_empty() {
                return Err((RouteError::BudgetExceeded { spent, cap }, reasons));
            }
            return Ok(Selection {
                ranked: rank(&cheaper),
                fallback_start: 0,
                excluded: reasons,
            });
        }

        let mut ranked = rank(&affordable);
        let fallback_start = ranked.len();
        // Under budget pressure the budget filter may have removed the
        // usual fallbacks. Keep the downgrade tiers behind the affordable
        // candidates so one failing backend does not fail the request.
        if downgrade_mode && affordable.len() < candidates.len() {
            let extra: Vec<_> = downgrade_pool(&mut reasons)
                .into_iter()
                .filter(|(i, _)| !ranked.iter().any(|(r, _)| r == i))
                .collect();
            ranked.extend(rank(&extra));
        }
        for (i, x) in &candidates {
            if !ranked.iter().any(|(r, _)| r == i) {
                reasons.push(format!(
                    "{}: est ${:.6} exceeds today's remaining budget",
                    self.slots[*i].backend.name(),
                    x.est_cost_usd
                ));
            }
        }
        Ok(Selection {
            ranked,
            fallback_start,
            excluded: reasons,
        })
    }

    fn score_inputs(&self, slot: &Slot, est_in: u32, max_tokens: u32) -> ScoreInputs {
        let summary = self
            .stats
            .get(slot.backend.name())
            .map(|s| s.summary())
            .unwrap_or(StatsSummary {
                window_samples: 0,
                p50_ms: None,
                p95_ms: None,
                error_rate: 0.0,
            });
        let half_life_ms = self.cfg.scoring.error_half_life_secs * 1_000;
        let error_rate = if half_life_ms > 0 {
            self.stats
                .get(slot.backend.name())
                .map(|s| s.decayed_error_rate(now_ms(), half_life_ms))
                .unwrap_or(0.0)
        } else {
            summary.error_rate
        };
        ScoreInputs {
            est_cost_usd: slot.backend.cost_usd(est_in, max_tokens),
            p95_ms: summary.p95_ms.unwrap_or(slot.cfg.expected_latency_ms),
            error_rate,
        }
    }

    /// Tries one backend up to `retry.max_attempts` times. A reply that
    /// breaks the `response_schema` is not retried as-is: it gets up to
    /// `structured.repair_attempts` repair calls on the same backend first.
    /// Returns `None` when the router should fall back to the next candidate.
    async fn try_backend(
        &self,
        id: u64,
        slot: &Slot,
        req: &RouteRequest,
        max_tokens: u32,
        attempts: &mut Vec<Attempt>,
    ) -> Option<(backend::CompletionResponse, Option<serde_json::Value>)> {
        let mut timeout = Duration::from_millis(slot.cfg.timeout_ms);
        if let Some(max) = req.max_latency_ms {
            timeout = timeout.min(Duration::from_millis(max));
        }
        let call = CompletionRequest {
            prompt: self.prompt_for(req),
            max_tokens,
            timeout,
            response_schema: req.response_schema.clone(),
            repair: false,
        };

        let mut n = 0;
        for retry in 1..=self.cfg.retry.max_attempts {
            n += 1;
            match self.call_once(id, slot, req, &call, n, attempts).await {
                CallResult::Valid(resp, parsed) => return Some((resp, parsed)),
                CallResult::Refused => return None,
                CallResult::Invalid { resp, errors } => {
                    return self
                        .repair(id, slot, req, &call, resp, errors, &mut n, attempts)
                        .await;
                }
                CallResult::Failed(e) => {
                    if !e.is_transient() || retry == self.cfg.retry.max_attempts {
                        return None;
                    }
                    tokio::time::sleep(self.backoff(retry)).await;
                }
            }
        }
        None
    }

    /// Asks the same backend to fix an invalid reply: the original prompt,
    /// the reply it gave and the validator's errors. Cheaper than re-running
    /// the whole request on the next (usually pricier) backend.
    #[allow(clippy::too_many_arguments)]
    async fn repair(
        &self,
        id: u64,
        slot: &Slot,
        req: &RouteRequest,
        call: &CompletionRequest,
        mut bad: backend::CompletionResponse,
        mut errors: Vec<String>,
        n: &mut u32,
        attempts: &mut Vec<Attempt>,
    ) -> Option<(backend::CompletionResponse, Option<serde_json::Value>)> {
        let mut invalid_idx = attempts.len() - 1;
        for _ in 0..self.cfg.structured.repair_attempts {
            let fix = CompletionRequest {
                prompt: structured::repair_prompt(&call.prompt, &bad.text, &errors),
                repair: true,
                ..call.clone()
            };
            *n += 1;
            self.repairs.fetch_add(1, Ordering::Relaxed);
            match self.call_once(id, slot, req, &fix, *n, attempts).await {
                CallResult::Valid(resp, parsed) => {
                    attempts[invalid_idx].repaired = true;
                    self.repairs_succeeded.fetch_add(1, Ordering::Relaxed);
                    self.telemetry.repair(true);
                    info!(backend = slot.backend.name(), "invalid output repaired");
                    return Some((resp, parsed));
                }
                CallResult::Invalid { resp, errors: e } => {
                    self.telemetry.repair(false);
                    invalid_idx = attempts.len() - 1;
                    bad = resp;
                    errors = e;
                }
                CallResult::Failed(_) | CallResult::Refused => {
                    self.telemetry.repair(false);
                    return None;
                }
            }
        }
        None
    }

    /// One call to one backend: breaker admission, the call itself, schema
    /// validation, accounting, the event and the `attempts` entry.
    async fn call_once(
        &self,
        id: u64,
        slot: &Slot,
        req: &RouteRequest,
        call: &CompletionRequest,
        attempt: u32,
        attempts: &mut Vec<Attempt>,
    ) -> CallResult {
        let name = slot.backend.name();
        let admitted = self
            .breakers
            .get_mut(name)
            .is_some_and(|mut b| b.try_acquire(now_ms()));
        if !admitted {
            debug!(backend = name, "breaker refused call");
            return CallResult::Refused;
        }

        let t0 = Instant::now();
        // Outer timeout guards against an adapter that ignores its own.
        let result = match tokio::time::timeout(
            call.timeout + Duration::from_millis(50),
            slot.backend.complete(call),
        )
        .await
        {
            Ok(r) => r,
            Err(_) => Err(BackendError::Transient(format!(
                "{name}: deadline exceeded"
            ))),
        };
        let latency_ms = elapsed_ms(t0);
        // A reply that breaks the schema is a failure for this backend, but
        // not one the breaker should see: the backend is reachable.
        let outcome = match (result, &req.response_schema) {
            (Ok(resp), Some(schema)) => match structured::check_reply(schema, &resp.text) {
                Ok(v) => CallResult::Valid(resp, Some(v)),
                Err(errors) => CallResult::Invalid { resp, errors },
            },
            (Ok(resp), None) => CallResult::Valid(resp, None),
            (Err(e), _) => CallResult::Failed(e),
        };
        let (ok, invalid) = match &outcome {
            CallResult::Valid(..) => (true, false),
            CallResult::Invalid { .. } => (false, true),
            _ => (false, false),
        };
        // Invalid output was still generated, so it still costs money.
        let (inp, out) = match &outcome {
            CallResult::Valid(r, _) | CallResult::Invalid { resp: r, .. } => {
                (r.input_tokens, r.output_tokens)
            }
            _ => (0, 0),
        };
        let cost = if ok || invalid {
            slot.backend.cost_usd(inp, out)
        } else {
            0.0
        };
        if invalid {
            self.invalid_outputs.fetch_add(1, Ordering::Relaxed);
            self.budget.add(cost, now_ms());
            self.tenant_spend_only(req.tenant.as_deref(), cost);
        }
        self.record(name, latency_ms, ok, inp, out, cost, !invalid)
            .await;
        self.telemetry.observe(name, latency_ms, ok, inp, out, cost);

        let error = match &outcome {
            CallResult::Invalid { errors, .. } => {
                Some(format!("invalid output: {}", errors.join("; ")))
            }
            CallResult::Failed(e) => Some(e.to_string()),
            _ => None,
        };
        let failure = (!ok).then_some(if invalid {
            "invalid_output"
        } else {
            "transport"
        });
        if let Some(e) = &error {
            warn!(backend = name, attempt, repair = call.repair, error = %e, "backend call failed");
        }
        self.events.publish(RouteEvent::Attempt {
            id,
            ts_ms: now_ms(),
            backend: name.to_string(),
            attempt,
            ok,
            latency_ms,
            repair: call.repair,
            failure,
            error: error.clone(),
        });
        attempts.push(Attempt {
            backend: name.to_string(),
            attempt,
            ok,
            latency_ms,
            cost_usd: cost,
            error,
            failure: failure.map(Into::into),
            repair: call.repair,
            repaired: false,
        });
        outcome
    }

    /// Exponential backoff with "equal jitter": half the capped delay is
    /// fixed and the other half is random, so retries never fire instantly
    /// but still spread out.
    fn backoff(&self, attempt: u32) -> Duration {
        let r = &self.cfg.retry;
        let exp = r
            .base_delay_ms
            .saturating_mul(1u64 << (attempt - 1).min(20))
            .min(r.max_delay_ms);
        let half = exp / 2;
        Duration::from_millis(half + (rand::random::<f64>() * (exp - half) as f64) as u64)
    }

    fn tenant_spend_only(&self, tenant: Option<&str>, cost: f64) {
        if let Some(mut t) = tenant.and_then(|t| self.tenants.get_mut(t)) {
            t.spend_usd += cost;
            t.today.add(cost, now_ms());
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn record(
        &self,
        name: &str,
        latency_ms: f64,
        ok: bool,
        inp: u32,
        out: u32,
        cost: f64,
        breaker: bool,
    ) {
        let now = now_ms();
        let sample = Sample {
            ts_ms: now,
            latency_ms,
            ok,
            input_tokens: inp,
            output_tokens: out,
            cost_usd: cost,
        };
        if let Some(mut st) = self.stats.get_mut(name) {
            st.record(sample);
        }
        let change = self
            .breakers
            .get_mut(name)
            .filter(|_| breaker)
            .map(|mut b| {
                let before = b.snapshot();
                let transition = if ok {
                    b.on_success()
                } else {
                    b.on_failure(now)
                };
                let after = b.snapshot();
                (before != after, transition, after)
            });
        self.writer.sample(name, sample).await;
        if let Some((changed, transition, snap)) = change {
            if let Some(state) = transition {
                self.events.publish(RouteEvent::Breaker {
                    ts_ms: now,
                    backend: name.to_string(),
                    state: state.as_str(),
                });
                info!(
                    backend = name,
                    state = state.as_str(),
                    "circuit breaker transition"
                );
            }
            self.telemetry.set_breaker(name, snap.state);
            if changed {
                self.writer.breaker(name, snap, now).await;
            }
        }
    }

    pub fn list_backends(&self) -> Vec<BackendStatus> {
        let now = now_ms();
        let max_tokens = self.cfg.server.default_max_tokens;
        self.slots
            .iter()
            .map(|slot| {
                let name = slot.backend.name();
                let (state, retry_in) = self
                    .breakers
                    .get(name)
                    .map(|b| (b.state(now), b.retry_in_ms(now)))
                    .unwrap_or((CircuitState::Closed, None));
                let x = self.score_inputs(slot, REFERENCE_PROMPT_TOKENS, max_tokens);
                BackendStatus {
                    name: name.to_string(),
                    model: slot.backend.model().to_string(),
                    tier: slot.backend.tier().to_string(),
                    enabled: slot.cfg.enabled,
                    configured: slot.backend.is_configured(),
                    healthy: slot.cfg.enabled
                        && slot.backend.is_configured()
                        && state != CircuitState::Open
                        && x.error_rate < 0.5,
                    circuit_state: state,
                    circuit_retry_in_ms: retry_in.filter(|_| state == CircuitState::Open),
                    score: scoring::score(&self.cfg.scoring, &x),
                    score_inputs: x,
                }
            })
            .collect()
    }

    pub fn get_metrics(&self) -> MetricsReport {
        let now = now_ms();
        MetricsReport {
            backends: self
                .slots
                .iter()
                .filter_map(|slot| {
                    let name = slot.backend.name();
                    self.stats.get(name).map(|st| BackendMetrics {
                        name: name.to_string(),
                        window: st.summary(),
                        totals: st.totals,
                    })
                })
                .collect(),
            spend_today_usd: self.budget.spent_today(now),
            daily_budget_usd: self.budget.cap(),
            budget_remaining_usd: self.budget.remaining(now),
            routed_requests: self.routed.load(Ordering::Relaxed),
            cache_hits: self.cache_hits.load(Ordering::Relaxed),
            failovers: self.failovers.load(Ordering::Relaxed),
            cache_entries: self.cache.len(),
            invalid_outputs: self.invalid_outputs.load(Ordering::Relaxed),
            repairs: self.repairs.load(Ordering::Relaxed),
            repairs_succeeded: self.repairs_succeeded.load(Ordering::Relaxed),
        }
    }

    fn slot(&self, name: &str) -> Option<&Slot> {
        self.slots.iter().find(|s| s.backend.name() == name)
    }
}

/// What `route` learns about a request as it goes, for its [`Decision`].
#[derive(Default)]
struct Trace {
    allowed_tiers: Option<Vec<String>>,
    ranked: Vec<RankedCandidate>,
    excluded: Vec<Exclusion>,
}

/// The request fields a decision keeps.
struct DecisionHead {
    task_type: Option<String>,
    tenant: Option<String>,
    structured: bool,
    prompt_preview: String,
}

/// The full explanation of one past request, served as
/// `router://decisions/{request_id}`: the ranking, every backend left out
/// and why, every attempt, and what it cost. Holds a prompt preview only.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct Decision {
    pub request_id: u64,
    pub ts_ms: u64,
    /// "routed", "cache_hit" or "failed".
    pub outcome: &'static str,
    pub task_type: Option<String>,
    pub tenant: Option<String>,
    pub structured: bool,
    pub prompt_preview: String,
    /// Tiers the task_type policy allowed (`None` = all).
    pub allowed_tiers: Option<Vec<String>>,
    /// The order backends were to be tried in, best first.
    pub ranked: Vec<RankedCandidate>,
    /// Every backend left out, with the reason.
    pub excluded: Vec<Exclusion>,
    pub attempts: Vec<Attempt>,
    pub backend: Option<String>,
    pub cost_usd: f64,
    pub latency_ms: Option<f64>,
    pub failovers: u32,
    pub downgraded: bool,
    /// An invalid reply was fixed by a repair call on the same backend.
    pub repaired: bool,
    pub error: Option<String>,
}

impl Decision {
    fn new(
        request_id: u64,
        ts_ms: u64,
        head: DecisionHead,
        trace: Trace,
        result: &Result<RouteOutcome, RouteError>,
    ) -> Self {
        let (outcome, attempts, error) = match result {
            Ok(o) if o.cached => ("cache_hit", vec![], None),
            Ok(o) => ("routed", o.attempts.clone(), None),
            Err(RouteError::AllFailed { attempts }) => {
                ("failed", attempts.clone(), Some(summarize(attempts)))
            }
            Err(e) => ("failed", vec![], Some(e.to_string())),
        };
        let ok = result.as_ref().ok();
        Self {
            request_id,
            ts_ms,
            outcome,
            task_type: head.task_type,
            tenant: head.tenant,
            structured: head.structured,
            prompt_preview: head.prompt_preview,
            allowed_tiers: trace.allowed_tiers,
            ranked: trace.ranked,
            excluded: trace.excluded,
            repaired: attempts.iter().any(|a| a.repaired),
            cost_usd: attempts.iter().map(|a| a.cost_usd).sum(),
            attempts,
            backend: ok.map(|o| o.backend.clone()),
            latency_ms: ok.map(|o| o.latency_ms),
            failovers: ok.map_or(0, |o| o.failovers),
            downgraded: ok.is_some_and(|o| o.downgraded),
            error,
        }
    }
}

fn to_exclusions(reasons: &[String]) -> Vec<Exclusion> {
    reasons
        .iter()
        .map(|r| match r.split_once(": ") {
            Some((b, why)) => Exclusion {
                backend: b.to_string(),
                reason: why.to_string(),
            },
            None => Exclusion {
                backend: String::new(),
                reason: r.clone(),
            },
        })
        .collect()
}

fn elapsed_ms(t: Instant) -> f64 {
    t.elapsed().as_secs_f64() * 1_000.0
}

fn default_backend_config(b: &dyn Backend) -> BackendConfig {
    BackendConfig {
        name: b.name().to_string(),
        kind: crate::config::BackendKind::Mock,
        model: b.model().to_string(),
        tier: b.tier().to_string(),
        base_url: None,
        api_key_env: None,
        input_usd_per_mtok: b.pricing().0,
        output_usd_per_mtok: b.pricing().1,
        timeout_ms: 30_000,
        expected_latency_ms: 1_000.0,
        enabled: true,
        mock: None,
    }
}
