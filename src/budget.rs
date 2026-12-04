//! Daily (UTC) spend tracking against a cap.

use std::sync::Mutex;

use crate::store::DAY_MS;

pub struct Budget {
    /// 0 or negative disables the cap.
    daily_usd: f64,
    /// (day number, USD spent that day)
    state: Mutex<(u64, f64)>,
}

impl Budget {
    pub fn new(daily_usd: f64, spent_today: f64, now_ms: u64) -> Self {
        Self {
            daily_usd,
            state: Mutex::new((now_ms / DAY_MS, spent_today)),
        }
    }

    pub fn cap(&self) -> Option<f64> {
        (self.daily_usd > 0.0).then_some(self.daily_usd)
    }

    pub fn spent_today(&self, now_ms: u64) -> f64 {
        let mut st = self.state.lock().unwrap();
        roll(&mut st, now_ms);
        st.1
    }

    pub fn remaining(&self, now_ms: u64) -> Option<f64> {
        self.cap()
            .map(|cap| (cap - self.spent_today(now_ms)).max(0.0))
    }

    /// Whether spending `cost` more today stays within the cap. Free calls
    /// are always affordable, even if concurrent requests already pushed
    /// spend slightly past the cap.
    pub fn affordable(&self, cost: f64, now_ms: u64) -> bool {
        if cost <= 0.0 {
            return true;
        }
        match self.cap() {
            None => true,
            Some(cap) => self.spent_today(now_ms) + cost <= cap,
        }
    }

    pub fn add(&self, cost: f64, now_ms: u64) {
        let mut st = self.state.lock().unwrap();
        roll(&mut st, now_ms);
        st.1 += cost;
    }
}

fn roll(st: &mut (u64, f64), now_ms: u64) {
    let day = now_ms / DAY_MS;
    if day != st.0 {
        *st = (day, 0.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracks_spend_and_caps() {
        let b = Budget::new(1.0, 0.25, 0);
        assert!(b.affordable(0.75, 0));
        assert!(!b.affordable(0.76, 0));
        b.add(0.5, 10);
        assert!((b.remaining(10).unwrap() - 0.25).abs() < 1e-9);
    }

    #[test]
    fn resets_at_utc_midnight() {
        let b = Budget::new(1.0, 0.9, DAY_MS - 1);
        assert!(!b.affordable(0.2, DAY_MS - 1));
        assert!(b.affordable(0.2, DAY_MS));
        assert_eq!(b.spent_today(DAY_MS), 0.0);
    }

    #[test]
    fn free_calls_stay_affordable_after_overshoot() {
        let b = Budget::new(1.0, 1.2, 0);
        assert!(!b.affordable(0.01, 0));
        assert!(b.affordable(0.0, 0));
    }

    #[test]
    fn zero_cap_means_unlimited() {
        let b = Budget::new(0.0, 1_000.0, 0);
        assert!(b.affordable(1e9, 0));
        assert_eq!(b.remaining(0), None);
    }
}
