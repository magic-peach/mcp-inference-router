//! Rolling per-backend statistics: a bounded window of recent samples for
//! latency percentiles and error rate, plus all-time totals.

use std::collections::VecDeque;

use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sample {
    pub ts_ms: u64,
    pub latency_ms: f64,
    pub ok: bool,
    pub input_tokens: u32,
    pub output_tokens: u32,
    pub cost_usd: f64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, schemars::JsonSchema)]
pub struct Totals {
    pub requests: u64,
    pub errors: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub spend_usd: f64,
}

impl Totals {
    pub fn add(&mut self, s: &Sample) {
        self.requests += 1;
        self.errors += u64::from(!s.ok);
        self.input_tokens += u64::from(s.input_tokens);
        self.output_tokens += u64::from(s.output_tokens);
        self.spend_usd += s.cost_usd;
    }
}

#[derive(Debug, Clone)]
pub struct BackendStats {
    window: VecDeque<Sample>,
    cap: usize,
    pub totals: Totals,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, schemars::JsonSchema)]
pub struct StatsSummary {
    /// Samples in the rolling window.
    pub window_samples: usize,
    pub p50_ms: Option<f64>,
    pub p95_ms: Option<f64>,
    /// Fraction of failed calls in the rolling window.
    pub error_rate: f64,
}

impl BackendStats {
    pub fn new(cap: usize) -> Self {
        Self {
            window: VecDeque::with_capacity(cap.min(4096)),
            cap: cap.max(1),
            totals: Totals::default(),
        }
    }

    /// Adds a sample to the window and the totals.
    pub fn record(&mut self, s: Sample) {
        self.totals.add(&s);
        self.push_window(s);
    }

    /// Adds a sample to the window only (used when reloading from SQLite,
    /// where totals are loaded separately).
    pub fn push_window(&mut self, s: Sample) {
        if self.window.len() == self.cap {
            self.window.pop_front();
        }
        self.window.push_back(s);
    }

    pub fn summary(&self) -> StatsSummary {
        // Latency percentiles cover successful calls only: a backend that
        // fails instantly (bad key, connection refused) must not look fast.
        // Failures are accounted for by `error_rate`.
        let mut lat: Vec<f64> = self
            .window
            .iter()
            .filter(|s| s.ok)
            .map(|s| s.latency_ms)
            .collect();
        lat.sort_by(f64::total_cmp);
        let errors = self.window.iter().filter(|s| !s.ok).count();
        StatsSummary {
            window_samples: self.window.len(),
            p50_ms: percentile(&lat, 50.0),
            p95_ms: percentile(&lat, 95.0),
            error_rate: if self.window.is_empty() {
                0.0
            } else {
                errors as f64 / self.window.len() as f64
            },
        }
    }
}

impl BackendStats {
    /// Error rate where each sample's weight halves every `half_life_ms`,
    /// smoothed with one pseudo-success: `Σ w·failed / (Σ w + 1)`.
    ///
    /// The plain window rate has a blind spot: once a backend's error rate
    /// pushes it down the ranking, it gets no traffic, so the rate never
    /// changes and the backend can stay shut out long after it recovered.
    /// Here old failures fade as time passes, so an idle backend drifts back
    /// up the ranking and gets traffic that measures it again. Recent
    /// samples still dominate, so a backend that is failing *now* stays
    /// penalised.
    pub fn decayed_error_rate(&self, now_ms: u64, half_life_ms: u64) -> f64 {
        if half_life_ms == 0 {
            return self.summary().error_rate;
        }
        let (mut fail, mut total) = (0.0, 0.0);
        for s in &self.window {
            let age = now_ms.saturating_sub(s.ts_ms) as f64;
            let w = 0.5f64.powf(age / half_life_ms as f64);
            total += w;
            if !s.ok {
                fail += w;
            }
        }
        fail / (total + 1.0)
    }
}

/// Nearest-rank percentile over already-sorted values.
pub fn percentile(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    Some(sorted[rank.clamp(1, sorted.len()) - 1])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(latency_ms: f64, ok: bool) -> Sample {
        Sample {
            ts_ms: 0,
            latency_ms,
            ok,
            input_tokens: 10,
            output_tokens: 5,
            cost_usd: 0.001,
        }
    }

    #[test]
    fn nearest_rank_percentiles() {
        let v: Vec<f64> = (1..=100).map(f64::from).collect();
        assert_eq!(percentile(&v, 50.0), Some(50.0));
        assert_eq!(percentile(&v, 95.0), Some(95.0));
        assert_eq!(percentile(&[7.0], 95.0), Some(7.0));
        assert_eq!(percentile(&[], 50.0), None);
    }

    #[test]
    fn window_is_bounded_but_totals_are_not() {
        let mut st = BackendStats::new(3);
        for i in 0..5 {
            st.record(s(f64::from(i), i % 2 == 0));
        }
        let sum = st.summary();
        assert_eq!(sum.window_samples, 3);
        // Window holds latencies 2,3,4; call 3 failed, so only 2 and 4
        // count toward latency.
        assert_eq!(sum.p50_ms, Some(2.0));
        assert_eq!(sum.p95_ms, Some(4.0));
        assert!((sum.error_rate - 1.0 / 3.0).abs() < 1e-9);
        assert_eq!(st.totals.requests, 5);
        assert_eq!(st.totals.errors, 2);
        assert_eq!(st.totals.input_tokens, 50);
    }

    #[test]
    fn fast_failures_do_not_lower_latency() {
        let mut st = BackendStats::new(10);
        st.record(s(500.0, true));
        for _ in 0..5 {
            st.record(s(0.01, false));
        }
        assert_eq!(st.summary().p95_ms, Some(500.0));
        assert!((st.summary().error_rate - 5.0 / 6.0).abs() < 1e-9);
    }

    #[test]
    fn empty_window_has_no_percentiles() {
        let sum = BackendStats::new(10).summary();
        assert_eq!(sum.p95_ms, None);
        assert_eq!(sum.error_rate, 0.0);
    }

    #[test]
    fn decayed_error_rate_fades_when_idle() {
        let mut st = BackendStats::new(10);
        for _ in 0..3 {
            st.record(s(10.0, false));
        }
        let fresh = st.decayed_error_rate(0, 1_000);
        assert!((fresh - 0.75).abs() < 1e-9, "{fresh}");
        // Three half-lives later, with no new traffic, the penalty has faded.
        let later = st.decayed_error_rate(3_000, 1_000);
        assert!(later < 0.3, "{later}");
        // Half-life 0 keeps the plain window rate.
        assert_eq!(st.decayed_error_rate(3_000, 0), 1.0);
    }
}
