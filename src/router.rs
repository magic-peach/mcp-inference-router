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
use crate::metrics::{BackendStats, Sample, StatsSummary, Totals};
use crate::scoring::{self, Limits, Rejection, ScoreInputs};
use crate::store::{Store, StoreWriter};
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
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct Attempt {
    pub backend: String,
    pub attempt: u32,
    pub ok: bool,
    pub latency_ms: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct RouteOutcome {
    pub response: String,
    pub backend: String,
    pub model: String,
    pub tier: String,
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
}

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

        Ok(Self {
            cache: PromptCache::new(cfg.cache),
            budget: Budget::new(cfg.budget.daily_usd, snap.spend_today_usd, now),
            writer: store.spawn_writer(),
            cfg,
            slots,
            stats,
            breakers,
            telemetry,
            routed: AtomicU64::new(0),
            cache_hits: AtomicU64::new(0),
            failovers: AtomicU64::new(0),
        })
    }

    pub fn config(&self) -> &RouterConfig {
        &self.cfg
    }

    /// Waits for queued SQLite writes (used by tests and on shutdown).
    pub async fn flush(&self) {
        self.writer.flush().await;
    }

    #[tracing::instrument(skip_all, fields(task_type = req.task_type.as_deref().unwrap_or("-")))]
    pub async fn route(&self, req: RouteRequest) -> Result<RouteOutcome, RouteError> {
        let started = Instant::now();
        let now = now_ms();
        self.routed.fetch_add(1, Ordering::Relaxed);
        let max_tokens = req.max_tokens.unwrap_or(self.cfg.server.default_max_tokens);
        let task_type = req.task_type.as_deref();

        let key = PromptCache::key(task_type, max_tokens, &req.prompt);
        if let Some(hit) = self.cache.get(&key, now) {
            self.cache_hits.fetch_add(1, Ordering::Relaxed);
            self.telemetry.cache_hit();
            let (model, tier) = self
                .slot(&hit.backend)
                .map(|s| (s.backend.model().to_string(), s.backend.tier().to_string()))
                .unwrap_or_default();
            info!(backend = %hit.backend, "cache hit");
            return Ok(RouteOutcome {
                response: hit.text,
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
        let (ranked, fallback_start) = self.select(&req, max_tokens, now)?;
        debug!(candidates = ?ranked.iter().map(|(i, s)| (self.slots[*i].backend.name(), *s)).collect::<Vec<_>>(), "ranked");

        let mut attempts = Vec::new();
        for (pos, &(idx, score)) in ranked.iter().enumerate() {
            let slot = &self.slots[idx];
            match self
                .try_backend(slot, &req, max_tokens, &mut attempts)
                .await
            {
                Some(resp) => {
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
                    info!(
                        backend = slot.backend.name(),
                        score,
                        cost_usd = cost,
                        latency_ms,
                        failovers,
                        downgraded,
                        "routed"
                    );
                    return Ok(RouteOutcome {
                        response: resp.text,
                        backend: slot.backend.name().to_string(),
                        model: slot.backend.model().to_string(),
                        tier: slot.backend.tier().to_string(),
                        cost_usd: cost,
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
        Err(RouteError::AllFailed { attempts })
    }

    /// Filters by policy tier, breaker, hard limits and budget, then ranks.
    /// Returns the ranking and the index where budget-downgrade fallbacks
    /// begin (0 when the whole request is downgraded).
    fn select(
        &self,
        req: &RouteRequest,
        max_tokens: u32,
        now: u64,
    ) -> Result<(Vec<(usize, f64)>, usize), RouteError> {
        let limits = Limits {
            max_cost_usd: req.max_cost_usd,
            max_latency_ms: req.max_latency_ms.map(|v| v as f64),
        };
        let est_in = estimate_tokens(&req.prompt);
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
            return Err(RouteError::NoCandidates { reasons });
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
            if cheaper.is_empty() {
                self.telemetry.budget_rejected();
                return Err(RouteError::BudgetExceeded { spent, cap });
            }
            info!(spent, cap, "budget cap reached, downgrading");
            return Ok((rank(&cheaper), 0));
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
        Ok((ranked, fallback_start))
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
        ScoreInputs {
            est_cost_usd: slot.backend.cost_usd(est_in, max_tokens),
            p95_ms: summary.p95_ms.unwrap_or(slot.cfg.expected_latency_ms),
            error_rate: summary.error_rate,
        }
    }

    /// Tries one backend up to `retry.max_attempts` times. Returns `None`
    /// when the router should fall back to the next candidate.
    async fn try_backend(
        &self,
        slot: &Slot,
        req: &RouteRequest,
        max_tokens: u32,
        attempts: &mut Vec<Attempt>,
    ) -> Option<backend::CompletionResponse> {
        let name = slot.backend.name();
        let mut timeout = Duration::from_millis(slot.cfg.timeout_ms);
        if let Some(max) = req.max_latency_ms {
            timeout = timeout.min(Duration::from_millis(max));
        }
        let call = CompletionRequest {
            prompt: req.prompt.clone(),
            max_tokens,
            timeout,
        };

        for attempt in 1..=self.cfg.retry.max_attempts {
            let admitted = self
                .breakers
                .get_mut(name)
                .is_some_and(|mut b| b.try_acquire(now_ms()));
            if !admitted {
                debug!(backend = name, "breaker refused call");
                return None;
            }

            let t0 = Instant::now();
            // Outer timeout guards against an adapter that ignores its own.
            let result = match tokio::time::timeout(
                timeout + Duration::from_millis(50),
                slot.backend.complete(&call),
            )
            .await
            {
                Ok(r) => r,
                Err(_) => Err(BackendError::Transient(format!(
                    "{name}: deadline exceeded"
                ))),
            };
            let latency_ms = elapsed_ms(t0);
            let ok = result.is_ok();
            let (inp, out) = result
                .as_ref()
                .map(|r| (r.input_tokens, r.output_tokens))
                .unwrap_or((0, 0));
            let cost = if ok {
                slot.backend.cost_usd(inp, out)
            } else {
                0.0
            };
            self.record(name, latency_ms, ok, inp, out, cost).await;
            self.telemetry.observe(name, latency_ms, ok, inp, out, cost);

            match result {
                Ok(resp) => {
                    attempts.push(Attempt {
                        backend: name.to_string(),
                        attempt,
                        ok: true,
                        latency_ms,
                        error: None,
                    });
                    return Some(resp);
                }
                Err(e) => {
                    warn!(backend = name, attempt, error = %e, "backend call failed");
                    let transient = e.is_transient();
                    attempts.push(Attempt {
                        backend: name.to_string(),
                        attempt,
                        ok: false,
                        latency_ms,
                        error: Some(e.to_string()),
                    });
                    if !transient || attempt == self.cfg.retry.max_attempts {
                        return None;
                    }
                    tokio::time::sleep(self.backoff(attempt)).await;
                }
            }
        }
        None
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

    async fn record(&self, name: &str, latency_ms: f64, ok: bool, inp: u32, out: u32, cost: f64) {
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
        let change = self.breakers.get_mut(name).map(|mut b| {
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
        }
    }

    fn slot(&self, name: &str) -> Option<&Slot> {
        self.slots.iter().find(|s| s.backend.name() == name)
    }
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
