//! Live routing events for the console (`GET /api/events`, server-sent events).
//!
//! The router publishes every decision on a broadcast channel. Sending never
//! blocks and never fails the request: with no subscribers the event is
//! dropped, and a slow subscriber only loses old events.

use serde::Serialize;
use tokio::sync::broadcast;

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RouteEvent {
    Started {
        id: u64,
        ts_ms: u64,
        task_type: Option<String>,
        tenant: Option<String>,
        structured: bool,
        prompt_preview: String,
    },
    CacheHit {
        id: u64,
        ts_ms: u64,
        backend: String,
    },
    Ranked {
        id: u64,
        ts_ms: u64,
        /// Best first.
        candidates: Vec<RankedCandidate>,
        excluded: Vec<Exclusion>,
    },
    Attempt {
        id: u64,
        ts_ms: u64,
        backend: String,
        attempt: u32,
        ok: bool,
        latency_ms: f64,
        /// A repair call: the invalid reply and its errors sent back to the
        /// same backend.
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        repair: bool,
        /// "transport" (timeouts, 5xx, auth) or "invalid_output" (schema).
        #[serde(skip_serializing_if = "Option::is_none")]
        failure: Option<&'static str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    Breaker {
        ts_ms: u64,
        backend: String,
        state: &'static str,
    },
    Routed {
        id: u64,
        ts_ms: u64,
        backend: String,
        cost_usd: f64,
        latency_ms: f64,
        failovers: u32,
        downgraded: bool,
    },
    Failed {
        id: u64,
        ts_ms: u64,
        error: String,
    },
    Chaos {
        ts_ms: u64,
        backend: String,
        mode: String,
    },
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct RankedCandidate {
    pub backend: String,
    pub tier: String,
    pub score: f64,
    pub est_cost_usd: f64,
    pub p95_ms: f64,
    pub error_rate: f64,
    /// Only reached because the budget forced a downgrade.
    pub budget_fallback: bool,
}

/// A backend that was not considered, and why. "Every no has a reason."
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct Exclusion {
    pub backend: String,
    pub reason: String,
}

#[derive(Clone)]
pub struct EventBus {
    tx: broadcast::Sender<RouteEvent>,
}

impl EventBus {
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(512);
        Self { tx }
    }

    pub fn publish(&self, ev: RouteEvent) {
        let _ = self.tx.send(ev);
    }

    pub fn subscribe(&self) -> broadcast::Receiver<RouteEvent> {
        self.tx.subscribe()
    }
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new()
    }
}
