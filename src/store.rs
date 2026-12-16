//! SQLite persistence for rolling metrics, totals, breaker state and daily
//! spend.
//!
//! MCP clients start and stop stdio servers freely (one per editor window,
//! restarted on config reload), so anything kept only in memory would reset
//! constantly. Reads happen once at startup to warm the in-memory cache.
//! Writes go through a background task so the request path never waits
//! on disk.

use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;

use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
use sqlx::{Row, SqlitePool};
use tokio::sync::{mpsc, oneshot};

use crate::breaker::{BreakerSnapshot, CircuitState};
use crate::metrics::{Sample, Totals};

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS samples (
    id            INTEGER PRIMARY KEY,
    backend       TEXT    NOT NULL,
    ts_ms         INTEGER NOT NULL,
    latency_ms    REAL    NOT NULL,
    ok            INTEGER NOT NULL,
    input_tokens  INTEGER NOT NULL,
    output_tokens INTEGER NOT NULL,
    cost_usd      REAL    NOT NULL
);
CREATE INDEX IF NOT EXISTS samples_backend_ts ON samples (backend, ts_ms);

CREATE TABLE IF NOT EXISTS totals (
    backend       TEXT PRIMARY KEY,
    requests      INTEGER NOT NULL,
    errors        INTEGER NOT NULL,
    input_tokens  INTEGER NOT NULL,
    output_tokens INTEGER NOT NULL,
    spend_usd     REAL    NOT NULL
);

CREATE TABLE IF NOT EXISTS breakers (
    backend              TEXT PRIMARY KEY,
    state                TEXT    NOT NULL,
    consecutive_failures INTEGER NOT NULL,
    opened_at_ms         INTEGER NOT NULL,
    half_open_successes  INTEGER NOT NULL,
    updated_at_ms        INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS daily_spend (
    day       INTEGER PRIMARY KEY,
    spend_usd REAL NOT NULL
);

-- One row per routed request: the ranking, exclusions, attempts and cost,
-- as JSON. Served as router://decisions/{request_id}. Pruned to the last
-- server.decisions_keep rows.
CREATE TABLE IF NOT EXISTS decisions (
    request_id INTEGER PRIMARY KEY,
    ts_ms      INTEGER NOT NULL,
    body       TEXT    NOT NULL
);
"#;

pub const DAY_MS: u64 = 86_400_000;

/// Raw samples older than this are pruned at startup; totals are kept.
const SAMPLE_RETENTION_MS: u64 = 7 * DAY_MS;

#[derive(Clone)]
pub struct Store {
    pool: SqlitePool,
}

/// Everything needed to rebuild in-memory state after a restart.
#[derive(Debug, Default)]
pub struct Snapshot {
    pub windows: HashMap<String, Vec<Sample>>,
    pub totals: HashMap<String, Totals>,
    pub breakers: HashMap<String, BreakerSnapshot>,
    pub spend_today_usd: f64,
}

impl Store {
    /// Opens (creating if needed) the database. `":memory:"` gives a private
    /// in-memory database, which tests use.
    pub async fn open(path: &str) -> anyhow::Result<Self> {
        let (opts, max_conns) = if path == ":memory:" {
            (SqliteConnectOptions::from_str("sqlite::memory:")?, 1)
        } else {
            (
                SqliteConnectOptions::new()
                    .filename(path)
                    .create_if_missing(true)
                    .journal_mode(SqliteJournalMode::Wal),
                4,
            )
        };
        let opts = opts.busy_timeout(Duration::from_secs(5));
        let pool = SqlitePoolOptions::new()
            .max_connections(max_conns)
            .connect_with(opts)
            .await?;
        sqlx::raw_sql(SCHEMA).execute(&pool).await?;
        Ok(Self { pool })
    }

    pub async fn record_sample(&self, backend: &str, s: &Sample) -> anyhow::Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO samples (backend, ts_ms, latency_ms, ok, input_tokens, output_tokens, cost_usd)
             VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(backend)
        .bind(s.ts_ms as i64)
        .bind(s.latency_ms)
        .bind(s.ok)
        .bind(i64::from(s.input_tokens))
        .bind(i64::from(s.output_tokens))
        .bind(s.cost_usd)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO totals (backend, requests, errors, input_tokens, output_tokens, spend_usd)
             VALUES (?, 1, ?, ?, ?, ?)
             ON CONFLICT (backend) DO UPDATE SET
               requests      = requests + 1,
               errors        = errors + excluded.errors,
               input_tokens  = input_tokens + excluded.input_tokens,
               output_tokens = output_tokens + excluded.output_tokens,
               spend_usd     = spend_usd + excluded.spend_usd",
        )
        .bind(backend)
        .bind(i64::from(!s.ok))
        .bind(i64::from(s.input_tokens))
        .bind(i64::from(s.output_tokens))
        .bind(s.cost_usd)
        .execute(&mut *tx)
        .await?;
        if s.cost_usd > 0.0 {
            sqlx::query(
                "INSERT INTO daily_spend (day, spend_usd) VALUES (?, ?)
                 ON CONFLICT (day) DO UPDATE SET spend_usd = spend_usd + excluded.spend_usd",
            )
            .bind((s.ts_ms / DAY_MS) as i64)
            .bind(s.cost_usd)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn save_breaker(
        &self,
        backend: &str,
        b: &BreakerSnapshot,
        now_ms: u64,
    ) -> anyhow::Result<()> {
        sqlx::query(
            "INSERT INTO breakers (backend, state, consecutive_failures, opened_at_ms, half_open_successes, updated_at_ms)
             VALUES (?, ?, ?, ?, ?, ?)
             ON CONFLICT (backend) DO UPDATE SET
               state = excluded.state,
               consecutive_failures = excluded.consecutive_failures,
               opened_at_ms = excluded.opened_at_ms,
               half_open_successes = excluded.half_open_successes,
               updated_at_ms = excluded.updated_at_ms",
        )
        .bind(backend)
        .bind(b.state.as_str())
        .bind(i64::from(b.consecutive_failures))
        .bind(b.opened_at_ms as i64)
        .bind(i64::from(b.half_open_successes))
        .bind(now_ms as i64)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Loads the last `window` samples per backend, totals, breakers and
    /// today's spend. Also prunes raw samples past the retention period.
    pub async fn load(&self, window: usize, now_ms: u64) -> anyhow::Result<Snapshot> {
        sqlx::query("DELETE FROM samples WHERE ts_ms < ?")
            .bind(now_ms.saturating_sub(SAMPLE_RETENTION_MS) as i64)
            .execute(&self.pool)
            .await?;

        let mut snap = Snapshot::default();

        let rows = sqlx::query(
            "SELECT backend, ts_ms, latency_ms, ok, input_tokens, output_tokens, cost_usd FROM (
               SELECT *, ROW_NUMBER() OVER (PARTITION BY backend ORDER BY ts_ms DESC, id DESC) AS rn
               FROM samples
             ) WHERE rn <= ? ORDER BY backend, ts_ms, id",
        )
        .bind(window as i64)
        .fetch_all(&self.pool)
        .await?;
        for r in rows {
            let backend: String = r.get("backend");
            snap.windows.entry(backend).or_default().push(Sample {
                ts_ms: r.get::<i64, _>("ts_ms") as u64,
                latency_ms: r.get("latency_ms"),
                ok: r.get("ok"),
                input_tokens: r.get::<i64, _>("input_tokens") as u32,
                output_tokens: r.get::<i64, _>("output_tokens") as u32,
                cost_usd: r.get("cost_usd"),
            });
        }

        for r in sqlx::query("SELECT * FROM totals")
            .fetch_all(&self.pool)
            .await?
        {
            snap.totals.insert(
                r.get("backend"),
                Totals {
                    requests: r.get::<i64, _>("requests") as u64,
                    errors: r.get::<i64, _>("errors") as u64,
                    input_tokens: r.get::<i64, _>("input_tokens") as u64,
                    output_tokens: r.get::<i64, _>("output_tokens") as u64,
                    spend_usd: r.get("spend_usd"),
                },
            );
        }

        for r in sqlx::query("SELECT * FROM breakers")
            .fetch_all(&self.pool)
            .await?
        {
            let state: String = r.get("state");
            let Some(state) = CircuitState::parse(&state) else {
                continue;
            };
            snap.breakers.insert(
                r.get("backend"),
                BreakerSnapshot {
                    state,
                    consecutive_failures: r.get::<i64, _>("consecutive_failures") as u32,
                    opened_at_ms: r.get::<i64, _>("opened_at_ms") as u64,
                    half_open_successes: r.get::<i64, _>("half_open_successes") as u32,
                },
            );
        }

        snap.spend_today_usd = self.spend_for_day(now_ms / DAY_MS).await?;
        Ok(snap)
    }

    /// Stores one decision and prunes everything but the newest `keep`.
    pub async fn save_decision(
        &self,
        request_id: u64,
        ts_ms: u64,
        body: &str,
        keep: usize,
    ) -> anyhow::Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO decisions (request_id, ts_ms, body) VALUES (?, ?, ?)
             ON CONFLICT (request_id) DO UPDATE SET ts_ms = excluded.ts_ms, body = excluded.body",
        )
        .bind(request_id as i64)
        .bind(ts_ms as i64)
        .bind(body)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "DELETE FROM decisions WHERE request_id <=
               (SELECT request_id FROM decisions ORDER BY request_id DESC LIMIT 1 OFFSET ?)",
        )
        .bind(keep as i64)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// The stored decision for `request_id`, as JSON text.
    pub async fn decision(&self, request_id: u64) -> anyhow::Result<Option<String>> {
        Ok(
            sqlx::query_scalar("SELECT body FROM decisions WHERE request_id = ?")
                .bind(request_id as i64)
                .fetch_optional(&self.pool)
                .await?,
        )
    }

    /// The newest stored decision, as JSON text.
    pub async fn latest_decision(&self) -> anyhow::Result<Option<String>> {
        Ok(
            sqlx::query_scalar("SELECT body FROM decisions ORDER BY request_id DESC LIMIT 1")
                .fetch_optional(&self.pool)
                .await?,
        )
    }

    /// Highest request id ever stored, so a restarted process carries on
    /// numbering after it instead of reusing ids from 1.
    pub async fn max_request_id(&self) -> anyhow::Result<u64> {
        let v: Option<i64> = sqlx::query_scalar("SELECT MAX(request_id) FROM decisions")
            .fetch_one(&self.pool)
            .await?;
        Ok(v.unwrap_or(0).max(0) as u64)
    }

    pub async fn spend_for_day(&self, day: u64) -> anyhow::Result<f64> {
        let v: Option<f64> = sqlx::query_scalar("SELECT spend_usd FROM daily_spend WHERE day = ?")
            .bind(day as i64)
            .fetch_optional(&self.pool)
            .await?;
        Ok(v.unwrap_or(0.0))
    }

    /// Starts the background writer and returns a handle to it.
    pub fn spawn_writer(self) -> StoreWriter {
        let (tx, mut rx) = mpsc::channel::<Write>(4096);
        tokio::spawn(async move {
            while let Some(w) = rx.recv().await {
                let res = match w {
                    Write::Sample(backend, s) => self.record_sample(&backend, &s).await,
                    Write::Breaker(backend, b, now) => self.save_breaker(&backend, &b, now).await,
                    Write::Decision {
                        request_id,
                        ts_ms,
                        body,
                        keep,
                    } => self.save_decision(request_id, ts_ms, &body, keep).await,
                    Write::Flush(done) => {
                        let _ = done.send(());
                        Ok(())
                    }
                };
                if let Err(e) = res {
                    tracing::warn!(error = %e, "sqlite write failed");
                }
            }
        });
        StoreWriter { tx }
    }
}

enum Write {
    Sample(String, Sample),
    Breaker(String, BreakerSnapshot, u64),
    Decision {
        request_id: u64,
        ts_ms: u64,
        body: String,
        keep: usize,
    },
    Flush(oneshot::Sender<()>),
}

/// Cheap, cloneable handle that queues writes for the background task.
#[derive(Clone)]
pub struct StoreWriter {
    tx: mpsc::Sender<Write>,
}

impl StoreWriter {
    pub async fn sample(&self, backend: &str, s: Sample) {
        let _ = self.tx.send(Write::Sample(backend.to_string(), s)).await;
    }

    pub async fn breaker(&self, backend: &str, b: BreakerSnapshot, now_ms: u64) {
        let _ = self
            .tx
            .send(Write::Breaker(backend.to_string(), b, now_ms))
            .await;
    }

    pub async fn decision(&self, request_id: u64, ts_ms: u64, body: String, keep: usize) {
        let _ = self
            .tx
            .send(Write::Decision {
                request_id,
                ts_ms,
                body,
                keep,
            })
            .await;
    }

    /// Waits until every write queued before this call has been applied.
    pub async fn flush(&self) {
        let (done, wait) = oneshot::channel();
        if self.tx.send(Write::Flush(done)).await.is_ok() {
            let _ = wait.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(ts_ms: u64, ok: bool, cost: f64) -> Sample {
        Sample {
            ts_ms,
            latency_ms: ts_ms as f64,
            ok,
            input_tokens: 3,
            output_tokens: 4,
            cost_usd: cost,
        }
    }

    #[tokio::test]
    async fn round_trips_samples_totals_breakers_and_spend() {
        let now = 10 * DAY_MS + 1_000;
        let store = Store::open(":memory:").await.unwrap();
        for i in 0..5 {
            store
                .record_sample("a", &sample(now - 100 + i, i != 2, 0.01))
                .await
                .unwrap();
        }
        // Yesterday's spend must not count toward today.
        store
            .record_sample("b", &sample(now - DAY_MS, true, 1.0))
            .await
            .unwrap();
        let b = BreakerSnapshot {
            state: CircuitState::Open,
            consecutive_failures: 5,
            opened_at_ms: now,
            half_open_successes: 0,
        };
        store.save_breaker("a", &b, now).await.unwrap();

        let snap = store.load(3, now).await.unwrap();
        let w = &snap.windows["a"];
        assert_eq!(w.len(), 3);
        assert_eq!(
            w.iter().map(|s| s.ts_ms).collect::<Vec<_>>(),
            vec![now - 98, now - 97, now - 96]
        );
        assert_eq!(snap.totals["a"].requests, 5);
        assert_eq!(snap.totals["a"].errors, 1);
        assert_eq!(snap.totals["a"].input_tokens, 15);
        assert_eq!(snap.breakers["a"], b);
        assert!((snap.spend_today_usd - 0.05).abs() < 1e-9);
    }

    #[tokio::test]
    async fn prunes_old_samples_but_keeps_totals() {
        let now = 30 * DAY_MS;
        let store = Store::open(":memory:").await.unwrap();
        store
            .record_sample("a", &sample(now - 8 * DAY_MS, true, 0.0))
            .await
            .unwrap();
        let snap = store.load(10, now).await.unwrap();
        assert!(!snap.windows.contains_key("a"));
        assert_eq!(snap.totals["a"].requests, 1);
    }

    #[tokio::test]
    async fn writer_flush_applies_queued_writes() {
        let store = Store::open(":memory:").await.unwrap();
        let w = store.clone().spawn_writer();
        w.sample("a", sample(DAY_MS, true, 0.5)).await;
        w.flush().await;
        assert!((store.spend_for_day(1).await.unwrap() - 0.5).abs() < 1e-9);
    }

    #[tokio::test]
    async fn file_database_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("r.db");
        let path = path.to_str().unwrap();
        Store::open(path)
            .await
            .unwrap()
            .record_sample("a", &sample(DAY_MS, true, 0.0))
            .await
            .unwrap();
        let snap = Store::open(path)
            .await
            .unwrap()
            .load(10, DAY_MS)
            .await
            .unwrap();
        assert_eq!(snap.windows["a"].len(), 1);
    }

    #[tokio::test]
    async fn decisions_are_kept_newest_first_and_pruned() {
        let store = Store::open(":memory:").await.unwrap();
        assert_eq!(store.max_request_id().await.unwrap(), 0);
        assert!(store.latest_decision().await.unwrap().is_none());
        for id in 1..=5u64 {
            store
                .save_decision(id, id * 10, &format!("{{\"id\":{id}}}"), 3)
                .await
                .unwrap();
        }
        assert_eq!(store.max_request_id().await.unwrap(), 5);
        assert_eq!(
            store.latest_decision().await.unwrap().unwrap(),
            r#"{"id":5}"#
        );
        assert!(store.decision(3).await.unwrap().is_some());
        assert!(store.decision(2).await.unwrap().is_none(), "pruned to 3");
    }
}
