//! `router.toml` loading. API keys are never read from the file itself, only
//! the *name* of the environment variable that holds them.

use std::collections::HashMap;
use std::path::Path;

use anyhow::{Context, bail};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouterConfig {
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub scoring: ScoringConfig,
    #[serde(default)]
    pub breaker: BreakerConfig,
    #[serde(default)]
    pub retry: RetryConfig,
    #[serde(default)]
    pub budget: BudgetConfig,
    #[serde(default)]
    pub cache: CacheConfig,
    #[serde(default)]
    pub structured: StructuredConfig,
    /// task_type -> allowed backend tiers. The `default` key applies when a
    /// request has no task_type or one that is not listed.
    #[serde(default)]
    pub policy: HashMap<String, Vec<String>>,
    pub backends: Vec<BackendConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    /// SQLite file holding rolling metrics, breaker state and spend.
    #[serde(default = "default_db_path")]
    pub db_path: String,
    /// Address for the Prometheus `/metrics` endpoint. Empty disables it.
    #[serde(default = "default_metrics_addr")]
    pub metrics_addr: String,
    /// Number of recent samples per backend used for p50/p95/error rate.
    #[serde(default = "default_window")]
    pub metrics_window: usize,
    /// Output-token estimate used for pre-flight cost checks.
    #[serde(default = "default_max_tokens")]
    pub default_max_tokens: u32,
    /// Routing decisions kept in SQLite for `router://decisions/{id}`.
    #[serde(default = "default_decisions_keep")]
    pub decisions_keep: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            db_path: default_db_path(),
            metrics_addr: default_metrics_addr(),
            metrics_window: default_window(),
            default_max_tokens: default_max_tokens(),
            decisions_keep: default_decisions_keep(),
        }
    }
}

fn default_db_path() -> String {
    "router.db".into()
}
fn default_metrics_addr() -> String {
    "127.0.0.1:9464".into()
}
fn default_window() -> usize {
    200
}
fn default_max_tokens() -> u32 {
    512
}
fn default_decisions_keep() -> usize {
    500
}

/// `score = w_cost * cost_usd + w_latency * p95_ms + w_errors * error_rate`.
/// Lower is better. The weights also act as unit conversions, since the three
/// terms are in dollars, milliseconds and a 0..1 ratio.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScoringConfig {
    pub w_cost: f64,
    pub w_latency: f64,
    pub w_errors: f64,
    /// When > 0, a failure's weight in the error rate halves every this many
    /// seconds, so a backend that lost its traffic to errors earns it back
    /// over time. 0 uses the plain window error rate.
    #[serde(default)]
    pub error_half_life_secs: u64,
}

impl Default for ScoringConfig {
    fn default() -> Self {
        // $0.001 ~ 1 point, 1000ms ~ 1 point, 100% errors ~ 5 points.
        Self {
            w_cost: 1000.0,
            w_latency: 0.001,
            w_errors: 5.0,
            error_half_life_secs: 0,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BreakerConfig {
    /// Consecutive failures that trip the breaker open.
    pub failure_threshold: u32,
    /// How long the breaker stays open before allowing a probe.
    pub open_ms: u64,
    /// Concurrent probe requests allowed while half-open.
    pub half_open_max_calls: u32,
    /// Successful probes needed to close again.
    pub success_threshold: u32,
}

impl Default for BreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: 5,
            open_ms: 30_000,
            half_open_max_calls: 1,
            success_threshold: 2,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryConfig {
    /// Attempts per backend (1 = no retry) before falling back to the next.
    pub max_attempts: u32,
    pub base_delay_ms: u64,
    pub max_delay_ms: u64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 2,
            base_delay_ms: 100,
            max_delay_ms: 2_000,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum OverBudget {
    Reject,
    Downgrade,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BudgetConfig {
    /// Daily (UTC) spend cap in USD. 0 disables the cap.
    pub daily_usd: f64,
    pub on_exceeded: OverBudget,
    /// Tiers still allowed once the cap would be exceeded (downgrade mode).
    #[serde(default)]
    pub downgrade_tiers: Vec<String>,
    /// Daily (UTC) cap per tenant in USD, e.g. per candidate or per job
    /// run. 0 disables it. Tracked in memory for this process.
    #[serde(default)]
    pub per_tenant_daily_usd: f64,
}

impl Default for BudgetConfig {
    fn default() -> Self {
        Self {
            daily_usd: 0.0,
            on_exceeded: OverBudget::Reject,
            downgrade_tiers: vec![],
            per_tenant_daily_usd: 0.0,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheConfig {
    pub enabled: bool,
    pub ttl_secs: u64,
    pub max_entries: usize,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            ttl_secs: 600,
            max_entries: 1_000,
        }
    }
}

/// Structured-output handling (`response_schema`).
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StructuredConfig {
    /// Repair calls on the same backend before an invalid reply fails over.
    /// Each one sends the original prompt, the invalid reply and the
    /// validator's errors. 0 fails over straight away.
    #[serde(default = "default_repair_attempts")]
    pub repair_attempts: u32,
}

fn default_repair_attempts() -> u32 {
    1
}

impl Default for StructuredConfig {
    fn default() -> Self {
        Self {
            repair_attempts: default_repair_attempts(),
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum BackendKind {
    Openai,
    Anthropic,
    Groq,
    Ollama,
    Mock,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackendConfig {
    pub name: String,
    pub kind: BackendKind,
    pub model: String,
    pub tier: String,
    #[serde(default)]
    pub base_url: Option<String>,
    /// Name of the env var holding the API key (e.g. "OPENAI_API_KEY").
    #[serde(default)]
    pub api_key_env: Option<String>,
    #[serde(default)]
    pub input_usd_per_mtok: f64,
    #[serde(default)]
    pub output_usd_per_mtok: f64,
    #[serde(default = "default_timeout")]
    pub timeout_ms: u64,
    /// Latency prior used for scoring before any samples exist.
    #[serde(default = "default_expected_latency")]
    pub expected_latency_ms: f64,
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Only for `kind = "mock"`.
    #[serde(default)]
    pub mock: Option<MockConfig>,
}

fn default_timeout() -> u64 {
    30_000
}
fn default_expected_latency() -> f64 {
    1_000.0
}
fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MockConfig {
    pub latency_ms: u64,
    /// Uniform jitter added on top of `latency_ms`.
    #[serde(default)]
    pub jitter_ms: u64,
    /// Probability (0..1) that a call fails with a transient error.
    #[serde(default)]
    pub failure_rate: f64,
}

impl RouterConfig {
    pub fn load(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let path = path.as_ref();
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("reading config {}", path.display()))?;
        Self::from_toml(&raw)
    }

    pub fn from_toml(raw: &str) -> anyhow::Result<Self> {
        let cfg: RouterConfig = toml::from_str(raw).context("parsing router.toml")?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> anyhow::Result<()> {
        if self.backends.is_empty() {
            bail!("at least one [[backends]] entry is required");
        }
        let mut seen = std::collections::HashSet::new();
        for b in &self.backends {
            if !seen.insert(&b.name) {
                bail!("duplicate backend name {:?}", b.name);
            }
            if matches!(
                b.kind,
                BackendKind::Openai | BackendKind::Anthropic | BackendKind::Groq
            ) && b.api_key_env.is_none()
            {
                bail!("backend {:?} needs api_key_env", b.name);
            }
            if b.kind == BackendKind::Mock && b.mock.is_none() {
                bail!("mock backend {:?} needs a [backends.mock] table", b.name);
            }
        }
        if self.retry.max_attempts == 0 {
            bail!("retry.max_attempts must be >= 1");
        }
        if self.breaker.failure_threshold == 0 || self.breaker.success_threshold == 0 {
            bail!("breaker thresholds must be >= 1");
        }
        if self.structured.repair_attempts > 3 {
            bail!("structured.repair_attempts must be at most 3");
        }
        Ok(())
    }

    /// Tiers allowed for a task type, or `None` when any tier is allowed.
    pub fn allowed_tiers(&self, task_type: Option<&str>) -> Option<&[String]> {
        task_type
            .and_then(|t| self.policy.get(t))
            .or_else(|| self.policy.get("default"))
            .map(Vec::as_slice)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN: &str = r#"
        [policy]
        code = ["premium"]
        default = ["standard", "local"]

        [[backends]]
        name = "m"
        kind = "mock"
        model = "x"
        tier = "local"
        mock = { latency_ms = 5 }
    "#;

    #[test]
    fn parses_minimal_config_with_defaults() {
        let cfg = RouterConfig::from_toml(MIN).unwrap();
        assert_eq!(cfg.backends.len(), 1);
        assert_eq!(cfg.retry.max_attempts, 2);
        assert_eq!(cfg.structured.repair_attempts, 1);
        assert_eq!(cfg.allowed_tiers(Some("code")).unwrap(), ["premium"]);
        assert_eq!(
            cfg.allowed_tiers(Some("poetry")).unwrap(),
            ["standard", "local"]
        );
        assert_eq!(cfg.allowed_tiers(None).unwrap(), ["standard", "local"]);
    }

    #[test]
    fn rejects_hosted_backend_without_key_env() {
        let raw = r#"
            [[backends]]
            name = "oa"
            kind = "openai"
            model = "gpt"
            tier = "premium"
        "#;
        assert!(RouterConfig::from_toml(raw).is_err());
    }

    #[test]
    fn rejects_duplicate_names() {
        let raw = format!("{MIN}\n{}", &MIN[MIN.find("[[backends]]").unwrap()..]);
        assert!(RouterConfig::from_toml(&raw).is_err());
    }
}
