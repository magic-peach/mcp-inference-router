//! Backend scoring and hard filters.

use serde::Serialize;

use crate::config::ScoringConfig;

/// Inputs to the score for one backend and one request.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, schemars::JsonSchema)]
pub struct ScoreInputs {
    /// Estimated cost of this request on this backend.
    pub est_cost_usd: f64,
    /// Observed p95, or the configured prior when there are no samples yet.
    pub p95_ms: f64,
    pub error_rate: f64,
}

/// `w_cost * cost + w_latency * p95 + w_errors * error_rate`; lower is better.
pub fn score(w: &ScoringConfig, x: &ScoreInputs) -> f64 {
    w.w_cost * x.est_cost_usd + w.w_latency * x.p95_ms + w.w_errors * x.error_rate
}

/// Hard request constraints. A backend that violates either is never tried.
#[derive(Debug, Clone, Copy, Default)]
pub struct Limits {
    pub max_cost_usd: Option<f64>,
    pub max_latency_ms: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rejection {
    TooExpensive,
    TooSlow,
}

impl Limits {
    pub fn check(&self, x: &ScoreInputs) -> Result<(), Rejection> {
        if self.max_cost_usd.is_some_and(|m| x.est_cost_usd > m) {
            return Err(Rejection::TooExpensive);
        }
        if self.max_latency_ms.is_some_and(|m| x.p95_ms > m) {
            return Err(Rejection::TooSlow);
        }
        Ok(())
    }
}

/// Indices of `inputs` that pass `limits`, best score first. Ties keep
/// config order, so the order is deterministic.
pub fn rank(w: &ScoringConfig, limits: &Limits, inputs: &[ScoreInputs]) -> Vec<(usize, f64)> {
    let mut ranked: Vec<(usize, f64)> = inputs
        .iter()
        .enumerate()
        .filter(|(_, x)| limits.check(x).is_ok())
        .map(|(i, x)| (i, score(w, x)))
        .collect();
    ranked.sort_by(|a, b| a.1.total_cmp(&b.1));
    ranked
}

#[cfg(test)]
mod tests {
    use super::*;

    fn w() -> ScoringConfig {
        ScoringConfig {
            w_cost: 1000.0,
            w_latency: 0.001,
            w_errors: 5.0,
            error_half_life_secs: 0,
        }
    }

    fn x(cost: f64, p95: f64, err: f64) -> ScoreInputs {
        ScoreInputs {
            est_cost_usd: cost,
            p95_ms: p95,
            error_rate: err,
        }
    }

    #[test]
    fn score_is_the_weighted_sum() {
        let s = score(&w(), &x(0.002, 500.0, 0.1));
        assert!((s - (2.0 + 0.5 + 0.5)).abs() < 1e-9);
    }

    #[test]
    fn cheaper_wins_when_latency_and_errors_match() {
        let r = rank(
            &w(),
            &Limits::default(),
            &[x(0.01, 100.0, 0.0), x(0.001, 100.0, 0.0)],
        );
        assert_eq!(r[0].0, 1);
    }

    #[test]
    fn high_error_rate_outweighs_small_savings() {
        let r = rank(
            &w(),
            &Limits::default(),
            &[x(0.0, 100.0, 0.5), x(0.001, 100.0, 0.0)],
        );
        assert_eq!(r[0].0, 1);
    }

    #[test]
    fn weights_change_the_winner() {
        let fast_pricey = x(0.01, 200.0, 0.0);
        let slow_cheap = x(0.0, 4_000.0, 0.0);
        let by_cost = rank(&w(), &Limits::default(), &[fast_pricey, slow_cheap]);
        assert_eq!(by_cost[0].0, 1);
        let latency_heavy = ScoringConfig {
            w_latency: 0.01,
            ..w()
        };
        let by_latency = rank(
            &latency_heavy,
            &Limits::default(),
            &[fast_pricey, slow_cheap],
        );
        assert_eq!(by_latency[0].0, 0);
    }

    #[test]
    fn hard_filters_drop_candidates() {
        let limits = Limits {
            max_cost_usd: Some(0.005),
            max_latency_ms: Some(1_000.0),
        };
        assert_eq!(
            limits.check(&x(0.01, 10.0, 0.0)),
            Err(Rejection::TooExpensive)
        );
        assert_eq!(limits.check(&x(0.0, 2_000.0, 0.0)), Err(Rejection::TooSlow));
        let r = rank(
            &w(),
            &limits,
            &[
                x(0.01, 10.0, 0.0),
                x(0.0, 2_000.0, 0.0),
                x(0.001, 500.0, 0.0),
            ],
        );
        assert_eq!(r.iter().map(|(i, _)| *i).collect::<Vec<_>>(), vec![2]);
    }

    #[test]
    fn ties_keep_config_order() {
        let r = rank(
            &w(),
            &Limits::default(),
            &[x(0.0, 1.0, 0.0), x(0.0, 1.0, 0.0)],
        );
        assert_eq!(r[0].0, 0);
    }
}
