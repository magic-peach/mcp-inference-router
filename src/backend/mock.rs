//! A scriptable backend for tests, the bench and key-less demos.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;

use super::{Backend, BackendError, CompletionRequest, CompletionResponse, Meta, estimate_tokens};
use crate::config::MockConfig;

/// What a mock does on a given call.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum MockBehavior {
    /// Succeed after the configured latency (subject to `failure_rate`).
    Normal,
    /// Always fail with a transient error.
    Down,
    /// Always fail with a permanent error.
    Reject,
    /// Succeed, but ten times slower than configured.
    Slow,
    /// Succeed with a malformed reply (breaks structured output), every
    /// time, repairs included.
    Garbage,
    /// With a schema: the first reply breaks one field (a number written
    /// as text, e.g. "75k"); the repair call comes back valid.
    GarbageOnce,
}

impl MockBehavior {
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "normal" => Self::Normal,
            "down" => Self::Down,
            "reject" => Self::Reject,
            "slow" => Self::Slow,
            "garbage" => Self::Garbage,
            "garbage_once" => Self::GarbageOnce,
            _ => return None,
        })
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Down => "down",
            Self::Reject => "reject",
            Self::Slow => "slow",
            Self::Garbage => "garbage",
            Self::GarbageOnce => "garbage_once",
        }
    }
}

pub struct MockBackend {
    meta: Meta,
    cfg: MockConfig,
    behavior: Mutex<MockBehavior>,
    /// Calls numbered in this half-open range fail transiently (an outage).
    outage: Mutex<Option<(u64, u64)>>,
    calls: AtomicU64,
}

impl MockBackend {
    pub(crate) fn from_config(meta: Meta, cfg: MockConfig) -> Self {
        Self {
            meta,
            cfg,
            behavior: Mutex::new(MockBehavior::Normal),
            outage: Mutex::new(None),
            calls: AtomicU64::new(0),
        }
    }

    /// Convenience constructor for tests.
    pub fn new(name: &str, tier: &str, latency_ms: u64, pricing: (f64, f64)) -> Self {
        Self::from_config(
            Meta {
                name: name.into(),
                tier: tier.into(),
                model: format!("mock-{name}"),
                pricing,
            },
            MockConfig {
                latency_ms,
                jitter_ms: 0,
                failure_rate: 0.0,
            },
        )
    }

    pub fn with_failure_rate(mut self, rate: f64) -> Self {
        self.cfg.failure_rate = rate;
        self
    }

    pub fn with_jitter(mut self, jitter_ms: u64) -> Self {
        self.cfg.jitter_ms = jitter_ms;
        self
    }

    pub fn set_behavior(&self, b: MockBehavior) {
        *self.behavior.lock().unwrap() = b;
    }

    /// Fail calls `from..to` (0-based call index) transiently.
    pub fn set_outage(&self, from: u64, to: u64) {
        *self.outage.lock().unwrap() = Some((from, to));
    }

    pub fn behavior(&self) -> MockBehavior {
        *self.behavior.lock().unwrap()
    }

    pub fn calls(&self) -> u64 {
        self.calls.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl Backend for MockBackend {
    fn name(&self) -> &str {
        &self.meta.name
    }
    fn tier(&self) -> &str {
        &self.meta.tier
    }
    fn model(&self) -> &str {
        &self.meta.model
    }
    fn pricing(&self) -> (f64, f64) {
        self.meta.pricing
    }

    fn as_mock(&self) -> Option<&MockBackend> {
        Some(self)
    }

    async fn complete(&self, req: &CompletionRequest) -> Result<CompletionResponse, BackendError> {
        let n = self.calls.fetch_add(1, Ordering::Relaxed);
        let behavior = *self.behavior.lock().unwrap();
        let in_outage = self
            .outage
            .lock()
            .unwrap()
            .is_some_and(|(from, to)| (from..to).contains(&n));

        let jitter = if self.cfg.jitter_ms > 0 {
            (rand::random::<f64>() * self.cfg.jitter_ms as f64) as u64
        } else {
            0
        };
        let mut latency = Duration::from_millis(self.cfg.latency_ms + jitter);
        if behavior == MockBehavior::Slow {
            latency *= 10;
        }
        if latency > req.timeout {
            tokio::time::sleep(req.timeout).await;
            return Err(BackendError::Transient(format!(
                "{}: timed out after {:?}",
                self.meta.name, req.timeout
            )));
        }
        tokio::time::sleep(latency).await;

        match behavior {
            MockBehavior::Down => {
                return Err(BackendError::Transient(format!("{}: down", self.meta.name)));
            }
            MockBehavior::Reject => {
                return Err(BackendError::Permanent(format!(
                    "{}: rejected",
                    self.meta.name
                )));
            }
            MockBehavior::Garbage => {
                return Ok(CompletionResponse {
                    text: "Sure! Here's what I found: {\"title\": \"Software Engineer\", stipend: up to".into(),
                    input_tokens: estimate_tokens(&req.prompt),
                    output_tokens: req.max_tokens.min(24),
                });
            }
            MockBehavior::GarbageOnce if !req.repair => {
                if let Some(schema) = &req.response_schema {
                    return Ok(CompletionResponse {
                        text: break_one_field(schema).to_string(),
                        input_tokens: estimate_tokens(&req.prompt),
                        output_tokens: req.max_tokens.min(64),
                    });
                }
            }
            MockBehavior::Normal | MockBehavior::Slow | MockBehavior::GarbageOnce => {}
        }
        if in_outage || rand::random::<f64>() < self.cfg.failure_rate {
            return Err(BackendError::Transient(format!(
                "{}: simulated 503",
                self.meta.name
            )));
        }

        let output_tokens = req.max_tokens.min(64);
        let text = match &req.response_schema {
            Some(schema) => crate::structured::synthesize(schema).to_string(),
            None => format!("[{}] echo: {}", self.meta.name, req.prompt),
        };
        Ok(CompletionResponse {
            text,
            input_tokens: estimate_tokens(&req.prompt),
            output_tokens,
        })
    }
}

/// A schema-shaped value with one field wrong the way models get it wrong:
/// the first numeric property written as text ("75k"), or failing that,
/// the first enum property set to a value outside the enum.
fn break_one_field(schema: &serde_json::Value) -> serde_json::Value {
    use serde_json::Value;
    let mut v = crate::structured::synthesize(schema);
    let props = schema.get("properties").and_then(Value::as_object);
    let (Some(props), Some(obj)) = (props, v.as_object_mut()) else {
        return Value::String("75k".into());
    };
    let is_numeric = |s: &Value| {
        let t = s.get("type");
        let has = |n: &str| match t {
            Some(Value::String(x)) => x == n,
            Some(Value::Array(a)) => a.iter().any(|x| x == n),
            _ => false,
        };
        has("integer") || has("number")
    };
    // Prefer the schema's `required` order: serde_json sorts `properties`
    // by key, which says nothing about which field matters.
    let required = schema
        .get("required")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter_map(|k| props.get_key_value(k));
    if let Some((k, _)) = required.chain(props.iter()).find(|(_, s)| is_numeric(s)) {
        obj.insert(k.clone(), Value::String("75k".into()));
    } else if let Some((k, _)) = props.iter().find(|(_, s)| s.get("enum").is_some()) {
        obj.insert(k.clone(), Value::String("unspecified".into()));
    }
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req() -> CompletionRequest {
        CompletionRequest {
            prompt: "hello".into(),
            max_tokens: 16,
            timeout: Duration::from_secs(1),
            response_schema: None,
            repair: false,
        }
    }

    #[tokio::test]
    async fn normal_mock_echoes() {
        let m = MockBackend::new("a", "local", 1, (0.0, 0.0));
        let r = m.complete(&req()).await.unwrap();
        assert!(r.text.contains("hello"));
        assert_eq!(m.calls(), 1);
    }

    #[tokio::test]
    async fn outage_window_fails_only_inside_range() {
        let m = MockBackend::new("a", "local", 0, (0.0, 0.0));
        m.set_outage(1, 2);
        assert!(m.complete(&req()).await.is_ok());
        assert!(m.complete(&req()).await.unwrap_err().is_transient());
        assert!(m.complete(&req()).await.is_ok());
    }

    #[tokio::test]
    async fn garbage_once_breaks_a_field_then_answers_the_repair() {
        let schema = serde_json::json!({
            "type": "object",
            "required": ["stipend_inr_month"],
            "properties": {"stipend_inr_month": {"type": "integer"}}
        });
        let m = MockBackend::new("a", "local", 0, (0.0, 0.0));
        m.set_behavior(MockBehavior::GarbageOnce);
        let mut r = req();
        r.response_schema = Some(schema.clone());
        let first = m.complete(&r).await.unwrap();
        assert!(crate::structured::check_reply(&schema, &first.text).is_err());
        r.repair = true;
        let fixed = m.complete(&r).await.unwrap();
        assert!(crate::structured::check_reply(&schema, &fixed.text).is_ok());
    }

    #[tokio::test]
    async fn slow_mock_times_out() {
        let m = MockBackend::new("a", "local", 50, (0.0, 0.0));
        let mut r = req();
        r.timeout = Duration::from_millis(5);
        assert!(m.complete(&r).await.unwrap_err().is_transient());
    }
}
