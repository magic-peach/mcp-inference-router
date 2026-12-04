//! Per-backend circuit breaker: closed -> open -> half-open -> closed.
//!
//! Time is passed in as unix milliseconds rather than read from a clock, so
//! the state machine is deterministic in tests and its state can be written
//! to SQLite and restored by a later process.

use serde::{Deserialize, Serialize};

use crate::config::BreakerConfig;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CircuitState {
    Closed,
    Open,
    HalfOpen,
}

impl CircuitState {
    pub fn as_str(self) -> &'static str {
        match self {
            CircuitState::Closed => "closed",
            CircuitState::Open => "open",
            CircuitState::HalfOpen => "half_open",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "closed" => Some(Self::Closed),
            "open" => Some(Self::Open),
            "half_open" => Some(Self::HalfOpen),
            _ => None,
        }
    }

    /// Numeric value for the Prometheus gauge.
    pub fn as_gauge(self) -> f64 {
        match self {
            CircuitState::Closed => 0.0,
            CircuitState::HalfOpen => 1.0,
            CircuitState::Open => 2.0,
        }
    }
}

/// The persisted part of a breaker. In-flight probe counts are deliberately
/// not persisted: a restarted process has no requests in flight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BreakerSnapshot {
    pub state: CircuitState,
    pub consecutive_failures: u32,
    pub opened_at_ms: u64,
    pub half_open_successes: u32,
}

#[derive(Debug, Clone)]
pub struct CircuitBreaker {
    cfg: BreakerConfig,
    state: CircuitState,
    consecutive_failures: u32,
    opened_at_ms: u64,
    half_open_in_flight: u32,
    half_open_successes: u32,
}

impl CircuitBreaker {
    pub fn new(cfg: BreakerConfig) -> Self {
        Self {
            cfg,
            state: CircuitState::Closed,
            consecutive_failures: 0,
            opened_at_ms: 0,
            half_open_in_flight: 0,
            half_open_successes: 0,
        }
    }

    pub fn restore(cfg: BreakerConfig, snap: BreakerSnapshot) -> Self {
        Self {
            cfg,
            state: snap.state,
            consecutive_failures: snap.consecutive_failures,
            opened_at_ms: snap.opened_at_ms,
            half_open_in_flight: 0,
            half_open_successes: snap.half_open_successes,
        }
    }

    pub fn snapshot(&self) -> BreakerSnapshot {
        BreakerSnapshot {
            state: self.state,
            consecutive_failures: self.consecutive_failures,
            opened_at_ms: self.opened_at_ms,
            half_open_successes: self.half_open_successes,
        }
    }

    /// State as an observer at `now` would see it: an open breaker whose
    /// cool-down has elapsed reports half-open.
    pub fn state(&self, now_ms: u64) -> CircuitState {
        if self.state == CircuitState::Open && self.cooldown_elapsed(now_ms) {
            CircuitState::HalfOpen
        } else {
            self.state
        }
    }

    /// Milliseconds until an open breaker allows a probe.
    pub fn retry_in_ms(&self, now_ms: u64) -> Option<u64> {
        (self.state == CircuitState::Open)
            .then(|| (self.opened_at_ms + self.cfg.open_ms).saturating_sub(now_ms))
    }

    /// Whether a call could be admitted right now, without reserving a slot.
    pub fn is_available(&self, now_ms: u64) -> bool {
        match self.state(now_ms) {
            CircuitState::Closed => true,
            CircuitState::Open => false,
            CircuitState::HalfOpen => {
                // A freshly elapsed open breaker has no probes in flight yet.
                self.state == CircuitState::Open
                    || self.half_open_in_flight < self.cfg.half_open_max_calls
            }
        }
    }

    /// Reserve permission to call. Must be followed by exactly one
    /// `on_success` or `on_failure`.
    pub fn try_acquire(&mut self, now_ms: u64) -> bool {
        if self.state == CircuitState::Open && self.cooldown_elapsed(now_ms) {
            self.state = CircuitState::HalfOpen;
            self.half_open_in_flight = 0;
            self.half_open_successes = 0;
        }
        match self.state {
            CircuitState::Closed => true,
            CircuitState::Open => false,
            CircuitState::HalfOpen => {
                if self.half_open_in_flight < self.cfg.half_open_max_calls {
                    self.half_open_in_flight += 1;
                    true
                } else {
                    false
                }
            }
        }
    }

    /// Returns the new state if this call changed it.
    pub fn on_success(&mut self) -> Option<CircuitState> {
        match self.state {
            CircuitState::Closed => {
                self.consecutive_failures = 0;
                None
            }
            CircuitState::HalfOpen => {
                self.half_open_in_flight = self.half_open_in_flight.saturating_sub(1);
                self.half_open_successes += 1;
                if self.half_open_successes >= self.cfg.success_threshold {
                    self.state = CircuitState::Closed;
                    self.consecutive_failures = 0;
                    self.half_open_successes = 0;
                    Some(CircuitState::Closed)
                } else {
                    None
                }
            }
            // A late success from a call admitted before the breaker opened.
            CircuitState::Open => None,
        }
    }

    /// Returns the new state if this call changed it.
    pub fn on_failure(&mut self, now_ms: u64) -> Option<CircuitState> {
        match self.state {
            CircuitState::Closed => {
                self.consecutive_failures += 1;
                if self.consecutive_failures >= self.cfg.failure_threshold {
                    self.trip(now_ms);
                    Some(CircuitState::Open)
                } else {
                    None
                }
            }
            CircuitState::HalfOpen => {
                self.trip(now_ms);
                Some(CircuitState::Open)
            }
            CircuitState::Open => None,
        }
    }

    fn trip(&mut self, now_ms: u64) {
        self.state = CircuitState::Open;
        self.opened_at_ms = now_ms;
        self.half_open_in_flight = 0;
        self.half_open_successes = 0;
    }

    fn cooldown_elapsed(&self, now_ms: u64) -> bool {
        now_ms >= self.opened_at_ms + self.cfg.open_ms
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> BreakerConfig {
        BreakerConfig {
            failure_threshold: 3,
            open_ms: 1_000,
            half_open_max_calls: 1,
            success_threshold: 2,
        }
    }

    fn fail_n(b: &mut CircuitBreaker, n: u32, now: u64) {
        for _ in 0..n {
            assert!(b.try_acquire(now));
            b.on_failure(now);
        }
    }

    #[test]
    fn opens_after_threshold_consecutive_failures() {
        let mut b = CircuitBreaker::new(cfg());
        fail_n(&mut b, 2, 0);
        assert_eq!(b.state(0), CircuitState::Closed);
        fail_n(&mut b, 1, 0);
        assert_eq!(b.state(0), CircuitState::Open);
        assert!(!b.try_acquire(500));
        assert_eq!(b.retry_in_ms(500), Some(500));
    }

    #[test]
    fn success_resets_failure_count() {
        let mut b = CircuitBreaker::new(cfg());
        fail_n(&mut b, 2, 0);
        assert!(b.try_acquire(0));
        b.on_success();
        fail_n(&mut b, 2, 0);
        assert_eq!(b.state(0), CircuitState::Closed);
    }

    #[test]
    fn half_open_after_cooldown_limits_probes() {
        let mut b = CircuitBreaker::new(cfg());
        fail_n(&mut b, 3, 0);
        assert_eq!(b.state(1_000), CircuitState::HalfOpen);
        assert!(b.is_available(1_000));
        assert!(b.try_acquire(1_000));
        // Only one probe at a time.
        assert!(!b.is_available(1_000));
        assert!(!b.try_acquire(1_000));
    }

    #[test]
    fn half_open_closes_after_success_threshold() {
        let mut b = CircuitBreaker::new(cfg());
        fail_n(&mut b, 3, 0);
        assert!(b.try_acquire(1_000));
        assert_eq!(b.on_success(), None);
        assert!(b.try_acquire(1_000));
        assert_eq!(b.on_success(), Some(CircuitState::Closed));
        assert_eq!(b.state(1_000), CircuitState::Closed);
    }

    #[test]
    fn half_open_failure_reopens_with_fresh_cooldown() {
        let mut b = CircuitBreaker::new(cfg());
        fail_n(&mut b, 3, 0);
        assert!(b.try_acquire(1_500));
        assert_eq!(b.on_failure(1_500), Some(CircuitState::Open));
        assert!(!b.try_acquire(2_000));
        assert!(b.try_acquire(2_500));
    }

    #[test]
    fn snapshot_round_trips() {
        let mut b = CircuitBreaker::new(cfg());
        fail_n(&mut b, 3, 42);
        let restored = CircuitBreaker::restore(cfg(), b.snapshot());
        assert_eq!(restored.state(100), CircuitState::Open);
        assert_eq!(restored.retry_in_ms(100), Some(942));
    }

    #[test]
    fn state_string_round_trips() {
        for s in [
            CircuitState::Closed,
            CircuitState::Open,
            CircuitState::HalfOpen,
        ] {
            assert_eq!(CircuitState::parse(s.as_str()), Some(s));
        }
    }
}
