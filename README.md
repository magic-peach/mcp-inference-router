# mcp-inference-router

[![CI](https://github.com/magic-peach/mcp-inference-router/actions/workflows/ci.yml/badge.svg)](https://github.com/magic-peach/mcp-inference-router/actions/workflows/ci.yml)

An MCP server, written in Rust, that gives an agent one tool for LLM completions and routes each request to the best backend: OpenAI, Anthropic, Groq or a local Ollama model.

For every request it scores the eligible backends on estimated cost, observed p95 latency and recent error rate, then tries them in order. Failing backends are retried with backoff, skipped by a circuit breaker, and replaced by the next-best backend. A daily budget either rejects requests or moves them to cheaper tiers. Routing state is kept in SQLite, so it survives the frequent restarts that MCP clients put stdio servers through.

Built with [`rmcp`](https://crates.io/crates/rmcp) (the official Rust MCP SDK), tokio, sqlx/SQLite, DashMap, reqwest, axum and prometheus.

The design doc, [docs/DESIGN.md](docs/DESIGN.md), covers the alternatives considered, the failure modes and the open issues.

## MCP surface

The server declares three capabilities: `tools`, `resources` (with `subscribe`) and `prompts`.

### Tools

Every tool advertises an `outputSchema` that its `structuredContent` matches (checked in `tests/mcp_stdio.rs`), and carries annotations, so a client can tell which calls are safe to make without asking:

| Tool | Arguments | Returns | read-only | idempotent | open-world |
|---|---|---|:-:|:-:|:-:|
| `route_completion` | `prompt`, `task_type?`, `max_cost?` (USD), `max_latency_ms?`, `max_tokens?`, `tenant?`, `response_schema?` | response text, `parsed` JSON (with a schema), `request_id`, chosen backend/model/tier, total cost, latency, tokens, failovers, every attempt made (with its cost, and whether it was a repair), and `cached`/`downgraded` flags | no | no | yes |
| `route_batch` | `items[]` (`prompt`, `task_type?`, `tenant?`, `max_cost?`), `defaults?`, `concurrency?` | per-item results in input order, plus total cost, failovers, cache hits and requests per backend | no | no | yes |
| `explain_route` | same as `route_completion` | dry run: the order backends would be tried in, with scores, and the reason every other backend was left out. Calls nothing. | yes | yes | no |
| `list_backends` | none | per backend: health, circuit state (and time until the next probe), current score and its inputs | yes | yes | no |
| `get_metrics` | none | per backend: p50/p95 latency, error rate, tokens and spend; today's spend against the budget; cache hits, failovers, invalid outputs caught and repairs | yes | yes | no |
| `tenant_usage` | none | spend, requests, cache hits and failovers per `tenant`, most expensive first | yes | yes | no |

The two routing tools are not read-only (they spend money and change the router's statistics) but are not destructive either (`destructiveHint: false`): they only add. They are open-world because they call outside providers.

### Resources

| URI | What | Subscribable |
|---|---|:-:|
| `router://backends` | the same data as `list_backends` | yes: updated when a breaker changes state |
| `router://metrics` | the same data as `get_metrics` | yes: updated after every request |
| `router://decisions/latest` | the explanation of the most recent request | yes: updated after every request |
| `router://decisions/{request_id}` (template) | the explanation of a past request | no (a past decision doesn't change) |
| `router://tenants/{tenant}` (template) | one tenant's usage | no |

All are `application/json`. An unknown URI, request id or tenant returns `-32002` (resource not found).

### Prompts

| Prompt | Arguments | Returns |
|---|---|---|
| `extract_job_fields` | `posting_text`, `source_url?` | one user message with the extraction rules and the posting, plus the job schema in `_meta.response_schema` (and `task_type: "extract"`), ready to pass to `route_completion` |

## What's new in this version

| Feature | Why it matters for an agent product |
|---|---|
| **Structured outputs** (`response_schema`) | The router asks for JSON, extracts it (fences and chatter included), and validates it against the schema. A reply that breaks the schema fails over to the next backend and counts against that backend's error rate, *without* tripping its breaker (the backend is up; its output is wrong). Callers get `parsed`, which they can trust. Built for jobs like pulling stipend, post-conversion pay, work mode and location out of a posting into separate fields. |
| **Resources, prompts, annotations** | `router://decisions/{request_id}` and `router://decisions/latest` keep the explanation of every request; `router://backends` notifies subscribers when a breaker changes state; the `extract_job_fields` prompt; read-only/idempotent/open-world hints and a checked `outputSchema` on every tool. See [below](#resources-prompts-and-annotations). |
| **Repair before failover** (`[structured] repair_attempts`) | A reply that breaks the schema is sent back to the *same* backend once, with the validator's errors, before the router pays a pricier backend to redo the whole extraction. See [below](#repair-before-failover). |
| **`explain_route`** | A dry run of the routing decision: the ranked backends with their scores, and a reason for every backend that was left out (policy tier, open breaker, `max_cost`, `max_latency_ms`, budget). Every no has a reason. |
| **Per-tenant cost** (`tenant`, `budget.per_tenant_daily_usd`) | Attribute spend to a candidate, a job or a customer and cap it per day. `tenant_usage` answers "what does one user cost us per morning?". |
| **`route_batch`** | Bounded-concurrency batches (1-32 in flight) for nightly or morning runs over many postings. Order is kept and one failure doesn't stop the batch. |
| **Error-rate decay** (`scoring.error_half_life_secs`) | Fixes a blind spot in score-based routing: once errors push a backend down the ranking it gets no traffic, so its error rate never changes and it can stay shut out after it recovers. With a half-life, old failures fade, the backend drifts back up and gets traffic that measures it again. |
| **Web console + live events** | `--console` (or `server.metrics_addr` while running under an MCP client) serves a local UI: backend cards with circuit state and scores, spend against budget, a request panel (explain, route, batch, steady traffic), cost per tenant, and a live feed of every routing decision over server-sent events. |
| **Chaos controls** | Set any mock backend to `down`, `slow`, `garbage`, `garbage_once` or `reject` at runtime and watch retries, failover, the breaker opening, half-open probes and recovery. |

## Web console

```bash
cargo run --release -- --config configs/router.demo.toml --console
# open http://127.0.0.1:9464/
```

![Console with the economy backend's breaker open](docs/img/console-breaker-open.png)

`configs/router.demo.toml` uses four mock backends, a 6 s breaker cool-down and a 4 s error half-life, so a full outage-and-recovery cycle takes about 20 seconds. A quick demo:

1. Pick `task_type = extract`, keep *structured output* on, and press **Explain**: the ranking, plus why `premium` is excluded (tier not allowed for `extract`).
2. **Route**: economy wins and the validated JSON comes back in `parsed`.
3. **Start traffic**, then set `economy` to **down**: retries, then failover to the next backend. After three consecutive failures the breaker opens and the card turns red, with a countdown to the next probe.
4. Set `economy` back to **normal**: the half-open probe succeeds, the breaker closes and traffic returns.
5. Set `economy` to **garbage_once** and route again: the first reply has `stipend_inr_month` as the text `"75k"`, the attempt shows `invalid_output`, and a **repair** call to economy fixes it. No failover, and the attempts list both calls with their cost.
6. Wait a few seconds (the 4 s error half-life lets economy's score recover from step 5; right after an invalid reply, `local` outscores it and economy isn't tried at all), then set `economy` to **garbage**: the reply isn't JSON, the repair isn't either, and only then does the next backend answer. The breaker stays closed throughout, because economy is up; its output is wrong.

#### Which config for which part of the demo

| Part of the demo | Config | Why |
|---|---|---|
| Ranking, Explain, breaker open and recovery, `garbage_once` repair, `garbage` failover, budgets | `configs/router.demo.toml` | Four mock backends, no keys, no network. Fast breaker and error decay so each cycle takes seconds. |
| Extracting a real posting, failover from a mock to a real model, repair | `configs/router.demo-live.toml`, with `GROQ_API_KEY` exported | The same mocks, breaker and decay tuning, plus `groq-gpt-oss` (Groq `openai/gpt-oss-20b`) in the economy tier. Stores to `router-demo-live.db`. |

The mock backends never read the prompt. For a `response_schema` they return the smallest schema-valid value: every free-text string is `"mock"`, integers sit at their minimum (0 for pay), and enums take their first listed value. A mock reply is only evidence that routing and validation work, not an extraction.

`router.demo-live.toml` differs from `router.demo.toml` in three ways, so that Groq is the backend that answers when the mock `economy` backend is down:

- `extract` may use only the economy tier: mock `economy` and Groq. The mocks are free and never slow down, so with `local` and `standard` allowed they outscore Groq as soon as its real latency has been measured.
- The prompt cache is off, so sending the same posting twice reaches a backend both times.
- `default_max_tokens` is 2048. gpt-oss reasons before it answers, and at 512 some extractions came back empty (`finish_reason: length`).

A run that worked, in recording order:

1. **Start traffic**. Every request goes to mock `economy`; `groq-gpt-oss` shows as configured with no calls.
2. Set `economy` to **down**. Its breaker opens within a few seconds. **Stop traffic** as soon as it does: Groq's free tier allowed 10 requests a minute for gpt-oss-20b on the test account, and while `economy` is down every request goes to Groq.
3. Paste a posting and **Route**. `groq-gpt-oss` answers. The decision record lists `economy` as excluded (`circuit open`).
4. Set `economy` to **normal** and **Start traffic**: the half-open probe succeeds and the breaker closes. **Stop traffic**, wait about five seconds, set `economy` to **garbage_once** and **Route** the same posting: one invalid reply, one repair on `economy`, no failover. The repaired reply is mock data.

Without `GROQ_API_KEY` the live config still starts. `groq-gpt-oss` shows as not configured and is skipped, as in `router.toml`.

The console API is the same router the MCP tools use: `GET /api/backends`, `/api/metrics`, `/api/tenants`, `/api/events` (SSE), `/api/decisions/latest`, `/api/decisions/{id}`, `/api/job_schema`, `POST /api/route`, `/api/explain`, `/api/batch`, `/api/chaos`. It has no auth, so keep it on loopback.

## Resources, prompts and annotations

*Why it matters:* "why did I get this match?" becomes something a client can read back later over MCP, not a log line. Every no has a reason, and the reasons are kept.

**Decisions as resources.** Each request gets a `request_id` (in the tool result) and a stored decision: the task type and tenant, the policy tiers, the ranking with scores, every backend left out with its reason, every attempt (with cost, and whether it was a repair), the backend that answered, total cost and latency, or the error. Rejected requests are stored too, so "why did this fail?" has an answer. Read it with `router://decisions/{request_id}`, or `router://decisions/latest` for the most recent one:

```json
{ "request_id": 1, "outcome": "routed", "task_type": "chat", "backend": "economy", "failovers": 0,
  "excluded": [{ "backend": "premium", "reason": "tier premium not allowed" }], ... }
```

Decisions live in SQLite (the last `server.decisions_keep`, default 500) with the newest 64 also in memory, so they survive restarts. **Request ids carry on across restarts**: the router starts numbering after the highest id in the database. Before, every process started at 1, so a stored decision would have been overwritten by the next process's request 1. Only the first 120 characters of the prompt are stored, and none of the response: prompts can carry a candidate's personal details, and the explanation doesn't need them.

**Subscriptions.** `resources/subscribe` on `router://backends` gets a `notifications/resources/updated` whenever a breaker opens, goes half-open or closes; on `router://metrics` or `router://decisions/latest`, after every request. This is the legacy subscription mechanism (protocol versions up to 2025-11-25), which current clients use; see DESIGN §7.6 for `subscriptions/listen`.

**The `extract_job_fields` prompt** hands a client the extraction instructions and the schema in one call. The schema is defined once, in `src/job_schema.rs`, and the web console loads it from `GET /api/job_schema`, so the prompt and the console can't drift apart. It keeps stipend and post-conversion pay in separate fields, says to convert LPA to a monthly figure, says a list of cities is not "hybrid", and says not to infer anything about the candidate.

**Annotations and output schemas.** See the [tools table](#tools). `tests/mcp_stdio.rs` calls every tool, validates its `structuredContent` against its `outputSchema`, and checks that each schema is not vacuous (dropping a required field fails it).

### Showing it in Claude Code

1. Register the server with the demo config (absolute paths; local scope is the default):

   ```bash
   cargo build --release
   claude mcp add --transport stdio inference-router -- \
     "$PWD/target/release/mcp-inference-router" --config "$PWD/configs/router.demo.toml"
   ```

   The demo config's `db_path` is relative, so start `claude` from the repo root. `/mcp` should show `inference-router` as connected.
2. Type `/`: the prompt is listed as `/inference-router:extract_job_fields (MCP)`. Arguments go after the command, separated by spaces, in the prompt's order (`posting_text`, then `source_url`), for example `/mcp__inference-router__extract_job_fields "SWE Intern, 6 months, PPO. Stipend ₹75,000/month; ₹1.5L/month on conversion. Gurugram."`. Claude gets the extraction message and calls `route_completion` with the schema.
3. Type `@` and pick `inference-router:router://decisions/latest` from the menu (resources appear next to files), or type `@inference-router:router://decisions/latest` yourself, and ask "why did that go to economy?". The answer comes from the stored decision.

## Repair before failover

*Why it matters:* when a model gets one field wrong, re-asking the same cheap model to fix that field costs less than re-running the whole extraction on a pricier one.

With a `response_schema`, a reply that doesn't parse or doesn't validate is not retried as-is and doesn't fail over at once. The router first sends the same backend a repair call: the original prompt, the reply it gave, and the validator's error list, with the instruction "fix only these fields". Only if the repair is invalid too (or the call fails) does it fall back to the next backend.

```toml
[structured]
repair_attempts = 1   # 0 = fail over straight away; at most 3
```

In the response, the invalid attempt has `failure: "invalid_output"` and `repaired: true` when the repair that followed it worked, and the repair call itself has `repair: true`. From the demo config, with `economy` set to `garbage_once` (output trimmed):

```json
"backend": "economy", "failovers": 0, "cost_usd": 0.00012734,
"attempts": [
  { "backend": "economy", "attempt": 1, "ok": false, "latency_ms": 172.8, "cost_usd": 0.00005517,
    "error": "invalid output: /stipend_inr_month: \"75k\" is not of types \"null\", \"integer\"",
    "failure": "invalid_output", "repaired": true },
  { "backend": "economy", "attempt": 2, "ok": true, "latency_ms": 131.8, "cost_usd": 0.00007217, "repair": true }
]
```

With `economy` set to `garbage`, the repair fails too and the request moves on: `economy#1 invalid_output`, `economy#2 repair, invalid_output`, `local#1 ok`, `"failovers": 1`.

- **Cost.** Both calls are billed, to the daily budget and to the tenant, and `cost_usd` on the response is now the sum over `attempts` (before, it counted only the reply that was returned, so invalid replies were missing from it). `tests/failover.rs` checks that repairing on a $0.17/$0.36 backend costs less than failing over to a $10/$30 one.
- **Breaker.** Neither the invalid reply nor a failed repair counts towards the breaker; both count against the backend's error rate, as invalid output did before.
- **Metrics.** `get_metrics` reports `repairs` (repair calls made) and `repairs_succeeded`; Prometheus has `mir_repairs_total{outcome="fixed"|"failed"}`.

## Architecture

```mermaid
flowchart LR
    subgraph Clients
        CC[Claude Code]
        CU[Cursor]
    end
    CC & CU -- "MCP JSON-RPC over stdio" --> S[InferenceRouterServer<br/>rmcp tool router]
    S --> R[Router]

    subgraph R[Router]
        direction TB
        C{Prompt cache<br/>exact match + TTL} -- miss --> P[Policy filter<br/>task_type → tiers]
        P --> B[Breaker filter<br/>closed / half-open]
        B --> H[Hard limits<br/>max_cost, max_latency]
        H --> G[Budget check<br/>reject or downgrade]
        G --> SC[Score and rank<br/>w_cost·cost + w_latency·p95 + w_errors·err]
        SC --> X[Try in order<br/>retry with backoff + jitter,<br/>then fall back]
    end

    X --> OA[OpenAI] & AN[Anthropic] & GQ[Groq] & OL[Ollama]

    R <--> M[(In-memory state<br/>DashMap: stats, breakers)]
    M -- "async write-behind" --> DB[(SQLite, WAL<br/>samples, totals,<br/>breakers, daily spend)]
    DB -- "reload on startup" --> M
    R --> PR[Prometheus /metrics<br/>+ tracing logs on stderr]
```

| Module | Responsibility |
|---|---|
| `backend/` | The `Backend` trait plus adapters: OpenAI-compatible (also used for Groq), Anthropic Messages, Ollama `/api/chat`, and a scriptable mock. Errors are classified as **transient** (timeouts, 429, 5xx: retry) or **permanent** (auth, bad request, missing key: fall back immediately). |
| `breaker.rs` | Closed → open → half-open state machine. Time is passed in rather than read from a clock, so it is deterministic in tests and can be persisted. |
| `metrics.rs` | Bounded rolling window per backend (nearest-rank p50/p95 over successful calls, error rate over all calls) plus all-time totals. |
| `scoring.rs` | Score function, hard filters, deterministic ranking. |
| `store.rs` | SQLite schema, startup reload, background writer. |
| `cache.rs`, `budget.rs` | Prompt cache with TTL; UTC-day spend tracking. |
| `router.rs` | Ties it together: selection, retries, failover, accounting. |
| `server.rs` | The six MCP tools (with annotations), the resources and subscriptions, and the `extract_job_fields` prompt. |
| `job_schema.rs` | The job-posting schema shared by the prompt and the console. |
| `structured.rs` | JSON extraction from replies, schema validation, and schema-driven mock replies. |
| `events.rs` | Broadcast channel of routing events for the console. |
| `console.rs` | Web console, JSON API, SSE event stream and `/metrics`. |
| `telemetry.rs` | Prometheus registry, `/metrics` endpoint, tracing setup. |

## Design decision: stateless calls, persistent metrics

An MCP tool call carries no session state, and an MCP stdio server is short-lived. Claude Code and Cursor start one server per window or project, restart it whenever the config changes, and kill it on exit. A router that kept its latency history and breaker state only in memory would therefore:

- forget every p95 and error rate on restart, so it would keep routing to a backend that has been timing out all morning;
- reset an open circuit breaker to closed and send a burst of requests straight into a known outage;
- reset the daily spend to $0 each restart, making the budget cap meaningless.

The router therefore uses two layers:

1. **Hot path in memory.** Rolling windows and breakers live in `DashMap`s, so scoring a request costs no I/O and concurrent tool calls don't contend on a single lock.
2. **Durable state in SQLite.** Every attempt (latency, outcome, tokens, cost) is written to SQLite, along with each breaker state change and a running per-day spend. The writes are queued to a background task, so the request path never waits on disk. On startup the router reloads the last `metrics_window` samples per backend, the totals, the breaker snapshots and today's spend.

Some details:

- **Breaker time is wall-clock unix milliseconds**, not `Instant`, so an open breaker restored by a new process still knows when its cool-down ends.
- **In-flight half-open probes are not persisted.** A restarted process has no calls in flight.
- **WAL mode and a busy timeout** let several router processes (say, one for Claude Code and one for Cursor) share the same database file. Each process keeps its own in-memory view and re-syncs on restart. That is eventually consistent, which is fine for routing heuristics.
- **Raw samples are pruned after 7 days.** Totals and daily spend are kept.

The trade-off: two live processes don't see each other's updates until restart, and the budget is a soft cap, since concurrent requests can each pass the check before either records its spend. For a single developer's agents that is the right trade. A shared multi-tenant deployment would want a central store and atomic budget reservations instead.

## Routing in detail

1. **Cache.** The key is a SHA-256 of `(task_type, max_tokens, prompt)`. A hit returns immediately with `cost_usd = 0`.
2. **Policy.** `[policy]` maps `task_type` to allowed tiers; missing or unknown types use `default`. With no `[policy]` table, every tier is allowed.
3. **Breaker.** Open breakers are skipped. After `open_ms`, the breaker goes half-open and admits `half_open_max_calls` probes; `success_threshold` successes close it, and any failure reopens it.
4. **Hard limits.** `max_cost` is compared with the estimated cost (prompt chars / 4 input tokens, plus `max_tokens` output tokens at the backend's prices). `max_latency_ms` is compared with the backend's p95, or its `expected_latency_ms` prior before any samples exist, and also caps each call's timeout.
5. **Budget.** Candidates whose estimated cost would exceed today's remaining budget are dropped. If none remain, `on_exceeded = "reject"` fails the request, and `"downgrade"` retries selection over `downgrade_tiers`. Under budget pressure, downgrade tiers are also kept as last-resort fallbacks behind the affordable candidates. Zero-cost backends are always affordable.
6. **Score and try.** `score = w_cost·cost_usd + w_latency·p95_ms + w_errors·error_rate`, and lower wins. The weights double as unit conversions: the defaults (1000, 0.001, 5) make $0.001 ≈ 1 s of p95 ≈ 20% errors. Each backend gets `retry.max_attempts` tries, with exponential backoff and equal jitter (half the capped delay fixed, half random) between transient failures. After that, the router moves to the next backend.

Because the error rate is part of the score, a degrading backend loses traffic gradually, before its breaker trips. The breaker handles hard outages and the score handles slow degradation.

## Setup

Requires Rust 1.89+ (edition 2024; checked in CI).

```bash
git clone https://github.com/magic-peach/mcp-inference-router
cd mcp-inference-router
cargo build --release
```

Edit `router.toml` (models, prices, tiers, policy, weights) and export the keys for the backends you use:

```bash
export OPENAI_API_KEY=...
export ANTHROPIC_API_KEY=...
export GROQ_API_KEY=...
# Ollama needs no key; run `ollama serve` and `ollama pull llama3.2`.
```

A backend whose key is missing still loads but fails permanently when tried, so the router falls back past it. To try everything without keys, use `configs/router.mock.toml`.

Use absolute paths for `--config` and `server.db_path`, because MCP clients start the server from varying working directories.

### Claude Code

```bash
claude mcp add inference-router --scope user \
  -e OPENAI_API_KEY="$OPENAI_API_KEY" \
  -e ANTHROPIC_API_KEY="$ANTHROPIC_API_KEY" \
  -e GROQ_API_KEY="$GROQ_API_KEY" \
  -- /abs/path/mcp-inference-router/target/release/mcp-inference-router \
     --config /abs/path/mcp-inference-router/router.toml
```

Or commit a project-scoped `.mcp.json`:

```json
{
  "mcpServers": {
    "inference-router": {
      "command": "/abs/path/mcp-inference-router/target/release/mcp-inference-router",
      "args": ["--config", "/abs/path/mcp-inference-router/router.toml"],
      "env": {
        "OPENAI_API_KEY": "${OPENAI_API_KEY}",
        "ANTHROPIC_API_KEY": "${ANTHROPIC_API_KEY}",
        "GROQ_API_KEY": "${GROQ_API_KEY}"
      }
    }
  }
}
```

Check it with `claude mcp list`, or `/mcp` inside a session.

### Cursor

Add to `~/.cursor/mcp.json` (global) or `.cursor/mcp.json` (per project):

```json
{
  "mcpServers": {
    "inference-router": {
      "command": "/abs/path/mcp-inference-router/target/release/mcp-inference-router",
      "args": ["--config", "/abs/path/mcp-inference-router/router.toml"],
      "env": {
        "OPENAI_API_KEY": "sk-...",
        "ANTHROPIC_API_KEY": "sk-ant-...",
        "GROQ_API_KEY": "<your Groq API key>"
      }
    }
  }
}
```

Then enable it under Settings → MCP.

## Example calls

These are real outputs from the mock config (`configs/router.mock.toml`), shortened.

**`route_completion`** with `{"prompt": "Write a Rust function that reverses a string", "task_type": "code"}`. The `code` policy allows `premium` and `standard`; standard scores better (1.31 vs 8.83), so it wins:

```json
{
  "response": "[mock-standard] echo: Write a Rust function that reverses a string",
  "backend": "mock-standard", "model": "mock-standard", "tier": "standard",
  "cost_usd": 0.00013075, "latency_ms": 226.9,
  "input_tokens": 11, "output_tokens": 64,
  "cached": false, "downgraded": false, "failovers": 0,
  "attempts": [{ "backend": "mock-standard", "attempt": 1, "ok": true, "latency_ms": 226.8 }]
}
```

**`route_completion`** with `{"prompt": "Summarize: ...", "task_type": "summarize", "max_latency_ms": 500}`. The 500 ms limit filters out `mock-local` (prior p95 600 ms), which leaves `mock-economy`:

```json
{ "backend": "mock-economy", "tier": "economy", "cost_usd": 0.0000588, "latency_ms": 69.1, "failovers": 0 }
```

When a backend fails, `attempts` shows the whole path, for example `cheap#1 ✗, cheap#2 ✗, steady#1 ✓` with `"failovers": 1`. If nothing can serve the request, the tool returns an MCP error naming every candidate and why it was excluded or failed.

**`list_backends`**:

```json
{ "backends": [
  { "name": "mock-standard", "tier": "standard", "healthy": true, "circuit_state": "closed",
    "score": 1.313, "score_inputs": { "est_cost_usd": 0.0010865, "p95_ms": 226.8, "error_rate": 0.0 } },
  { "name": "mock-economy", "tier": "economy", "healthy": true, "circuit_state": "closed",
    "score": 0.621, "score_inputs": { "est_cost_usd": 0.00055198, "p95_ms": 69.1, "error_rate": 0.0 } },
  { "name": "mock-local", "tier": "local", "healthy": true, "circuit_state": "closed",
    "score": 0.6, "score_inputs": { "est_cost_usd": 0.0, "p95_ms": 600.0, "error_rate": 0.0 } }
] }
```

An open breaker shows `"circuit_state": "open"`, `"healthy": false`, and `circuit_retry_in_ms` until the next half-open probe.

The reported `score` is for a reference request (~1000-character prompt, `default_max_tokens` output), so backends can be compared at a glance.

**`get_metrics`**:

```json
{
  "backends": [
    { "name": "mock-standard", "window_samples": 1, "p50_ms": 226.8, "p95_ms": 226.8, "error_rate": 0.0,
      "totals": { "requests": 1, "errors": 0, "input_tokens": 11, "output_tokens": 64, "spend_usd": 0.00013075 } }
  ],
  "spend_today_usd": 0.00018957, "daily_budget_usd": 1.0, "budget_remaining_usd": 0.99981043,
  "routed_requests": 2, "cache_hits": 0, "failovers": 0, "cache_entries": 2
}
```

From an agent, it's enough to ask something like *"use route_completion with task_type summarize to summarise this file, keep it under a cent"* and the agent fills in `max_cost: 0.01`.

## Observability

**Prometheus.** `GET http://127.0.0.1:9464/metrics` (`server.metrics_addr`; set it to `""` to disable). All metrics carry the `mir_` prefix:

| Metric | Type | Labels |
|---|---|---|
| `mir_backend_requests_total` | counter | `backend`, `outcome` (ok/error) |
| `mir_backend_latency_seconds` | histogram | `backend` |
| `mir_tokens_total` | counter | `backend`, `direction` |
| `mir_cost_usd_total` | counter | `backend` |
| `mir_circuit_state` | gauge (0 closed, 1 half-open, 2 open) | `backend` |
| `mir_cache_hits_total`, `mir_failovers_total` | counter | |
| `mir_budget_events_total` | counter | `action` (rejected/downgraded) |
| `mir_repairs_total` | counter | `outcome` (fixed/failed) |
| `mir_spend_today_usd` | gauge | |

If several router processes run at once, only the first binds the port. The others log a warning and carry on without it.

**Logs.** Logs go to stderr, because stdout carries the MCP protocol. Use `RUST_LOG` to set the level (`info` by default; `debug` shows the full ranking per request) and `LOG_FORMAT=json` for JSON lines. Every routing decision, retry, fallback, breaker transition and budget downgrade is logged with structured fields.

## Tests

```bash
cargo test
cargo clippy --all-targets -- -D warnings
```

- **Unit tests (48):** structured-output extraction, validation, repair prompts and schema synthesis, decayed error rate, and breaker transitions (threshold, cool-down, probe limit, reopen, snapshot round-trip), scoring (weighted sum, filters, weight sensitivity, tie order), percentiles and window bounds, cache TTL/eviction/key, budget rollover and overshoot, SQLite round-trip/pruning/reopen, config validation, Prometheus rendering, mock behaviour.
- **`tests/failover.rs` (23):** request ids and stored decisions surviving a restart, a rejected request still recording why, mock backends with scripted outages prove failover, invalid structured output being repaired on the same backend (and failing over when the repair fails) without tripping the breaker, a repair costing less than a failover, `explain_route` reasons, per-tenant attribution and caps, batch ordering, chaos events, retry vs. no-retry on transient vs. permanent errors, error-rate steering before the breaker trips, breaker open → half-open → closed, all-down errors, `max_cost` filtering, task_type policy, budget reject/downgrade, downgrade fallback under budget pressure, cache hits, and **breaker and metrics surviving a restart** against the same SQLite file.
- **`tests/http_backends.rs` (6):** OpenAI/Groq, Anthropic and Ollama wire formats against `wiremock`, plus status-code classification and the empty-completion case.
- **`tests/mcp_stdio.rs` (6):** spawns the real binary and speaks MCP JSON-RPC over stdio: declared capabilities, tool list, failover through `route_completion`, tool errors, every tool's annotations and its output validated against its `outputSchema`, resources and templates (including not-found errors), `resources/subscribe` notifications when a breaker opens (and none after unsubscribing), and the `extract_job_fields` prompt.
- **`tests/live_router.rs` (1, ignored by default):** the full router over real HTTP against a local Ollama server. A backend with an unknown model fails with a real 404, which must be treated as permanent (not retried) before the router fails over to the OpenAI adapter pointed at Ollama's OpenAI-compatible `/v1`. The test then checks a cache hit and that the failure is still remembered after a restart from SQLite.
- **`tests/live.rs` (4, ignored by default):** real calls to OpenAI, Anthropic, Groq and a local Ollama server. Each one skips if its key is unset or its server is unreachable.

```bash
export OPENAI_API_KEY=... ANTHROPIC_API_KEY=... GROQ_API_KEY=...
cargo test --test live -- --ignored --nocapture
# LIVE_OPENAI_MODEL / LIVE_ANTHROPIC_MODEL / LIVE_GROQ_MODEL / LIVE_OLLAMA_MODEL override the models

# with `ollama serve` running and a model pulled:
LIVE_OLLAMA_MODEL=llama3.2 cargo test --test live_router -- --ignored --nocapture
```

### CI

[`ci.yml`](.github/workflows/ci.yml) runs on every push and pull request:

- `rustfmt` and `clippy -D warnings`
- the full test suite on Linux and macOS
- a build on the minimum supported Rust version (1.89)
- a 200-request benchmark smoke run, with its table in the job summary
- `tests/live.rs` and `tests/live_router.rs` against a real Ollama server installed on the runner, serving `qwen2.5:0.5b`

[`live-providers.yml`](.github/workflows/live-providers.yml) calls OpenAI, Anthropic and Groq once a week and on demand. It reads the keys from the repository secrets `OPENAI_API_KEY`, `ANTHROPIC_API_KEY` and `GROQ_API_KEY`, and skips any provider whose secret is not set. It never runs on pull requests.

### Live run

Run on 2026-12-04 with the stock `router.toml`. Ollama served `llama3.1:8b` locally, and the hosted keys were unset:

| check | result |
|---|---|
| `tests/live.rs`, Ollama `llama3.1:8b` | `"pong"` in 473 ms (17 in / 2 out tokens) |
| `route_completion` (`chat`) via the MCP binary | answered by `ollama-local` in 5.6 s warm (37.6 s on a cold model load) |
| same prompt again | served from cache in 0.03 ms, $0 |
| `tests/live_router.rs`, `llama3.1:8b` | unknown-model backend got HTTP 404, tried once (permanent), then failover to the OpenAI adapter on Ollama `/v1`: `"pong"` in 11 s cold; second call cached; after a restart the failing backend was ranked last and not tried |
| `tests/live.rs`, Groq `openai/gpt-oss-20b` | `"pong"` in 0.6 s |
| MCP binary, stock config, Groq key only | `chat` and `summarize` answered by Groq in 0.6–0.7 s; repeat served from cache; `max_cost` below Groq's estimate routed to local; `code` (premium/standard tiers, no keys) rejected with a reason for every backend |
| MCP binary, failover config on real Groq | a retired Groq model returned 404, was tried once, then failover to `gpt-oss-20b`; its breaker opened after 2 failures and stayed open, with the cool-down still running, after a restart; at $0.000056 of a $0.0001 cap the next request was downgraded to local |
| OpenAI / Anthropic without keys | skipped at selection (`configured: false` in `list_backends`) rather than retried or counted as errors |

Running against real providers found four problems that the mock tests had missed, all now fixed:

- Backends with missing keys were being counted as erroring.
- Instant failures dragged p95 toward 0 ms, which made a broken backend look fast.
- Groq retired `llama-3.3-70b-versatile` from on-demand use, so the stock config's Groq backend now uses `openai/gpt-oss-20b` ($0.17 / $0.36 per Mtok, from Groq's model docs).
- `gpt-oss` is a reasoning model. With a small `max_tokens` it can spend every token on hidden reasoning and return an empty answer (`finish_reason: "length"`). The router used to return and cache that empty string as a success. Empty completions are now a permanent error, so the router falls back to the next backend. The OpenAI adapter's wire format has since been verified against a real OpenAI-compatible server (Ollama's `/v1`, in `tests/live_router.rs`). Groq has been verified with a real key, as shown above. OpenAI and Anthropic have not yet been called with real keys, so the Anthropic adapter and OpenAI's own endpoint are so far verified only against recorded wire formats (`tests/http_backends.rs`).

## Benchmark

`bench/run.sh` (`cargo run --release --example bench`) sends 500 requests, 25 at a time, at four mock backends:

| mock | price in/out ($/Mtok) | latency | random failures |
|---|---|---|---|
| premium | 3 / 15 | 300–500 ms | 2% |
| standard | 0.25 / 2 | 150–300 ms | 5%, plus a hard outage on calls 30–89 |
| economy | 0.59 / 0.79 | 40–100 ms | 10% |
| local | free | 400–800 ms | 0% |

The workload is 30% `code`, 40% `chat`, 20% `summarize` and 10% untyped, with about 15% repeated prompts and a $0.05 daily cap in downgrade mode. One run on an Apple M3 Pro:

| backend | served | attempts | errors | p50 ms | p95 ms | cost USD |
|---|---:|---:|---:|---:|---:|---:|
| premium | 35 | 35 | 0 | 442 | 498 | 0.0439 |
| standard | 28 | 44 | 16 | 233 | 297 | 0.0042 |
| economy | 15 | 20 | 5 | 71 | 101 | 0.0017 |
| local | 356 | 356 | 0 | 601 | 773 | 0.0000 |

| metric | value |
|---|---:|
| succeeded | 500 / 500 |
| failed (all backends down) | 0 |
| rejected by budget | 0 |
| failovers | 11 |
| cache hits | 66 |
| downgraded by budget | 67 |
| route latency p50 / p95 / p99 | 532 / 774 / 798 ms |
| total cost | $0.0498 |
| wall time | 14.75 s (34 req/s) |

How to read it:

- **No request failed**, even though `standard` (the main `code` backend) had a 60-call outage and the other mocks fail randomly. 16 standard errors were absorbed by retries, 11 failovers to `premium`, and the breaker.
- **Most traffic went to `local`.** With the default weights, a free 600 ms model beats a $0.0003, 80 ms model once that model shows a ~10% error rate (5 × 0.1 = 0.5 points). Raise `w_latency` or lower `w_errors` if you would rather pay for speed.
- **The budget behaved as a soft cap.** Spend reached $0.0498 of $0.05; after that, 67 requests (including ones whose `code` policy had no affordable backend left) were moved to `local` instead of being rejected.
- Latency figures include the mocks' simulated sleeps. The router's own overhead is negligible next to them.

Results vary a little from run to run because the mocks' failures and jitter are random.

## Configuration reference

See `router.toml`; every key is commented there. Summary:

| Section | Keys |
|---|---|
| `[server]` | `db_path`, `metrics_addr`, `metrics_window`, `default_max_tokens`, `decisions_keep` |
| `[scoring]` | `w_cost`, `w_latency`, `w_errors` |
| `[breaker]` | `failure_threshold`, `open_ms`, `half_open_max_calls`, `success_threshold` |
| `[retry]` | `max_attempts` (per backend), `base_delay_ms`, `max_delay_ms` |
| `[budget]` | `daily_usd` (0 = off), `on_exceeded` (`reject` / `downgrade`), `downgrade_tiers` |
| `[cache]` | `enabled`, `ttl_secs`, `max_entries` |
| `[structured]` | `repair_attempts` (default 1, max 3) |
| `[policy]` | `<task_type> = [tiers...]`, plus `default` |
| `[[backends]]` | `name`, `kind` (`openai` / `anthropic` / `groq` / `ollama` / `mock`), `model`, `tier`, `base_url?`, `api_key_env`, `input_usd_per_mtok`, `output_usd_per_mtok`, `timeout_ms`, `expected_latency_ms`, `enabled`, `mock?` |

The prices in the sample `router.toml` are placeholders. Check each provider's current pricing before relying on the cost figures.

## Dependencies

All Rust crates; no non-Rust runtime dependencies. SQLite is bundled by `libsqlite3-sys`, and TLS uses rustls.

| Crate | Used for |
|---|---|
| `rmcp` (server, macros, transport-io) | MCP protocol, tool router, stdio transport |
| `tokio` | async runtime, timers, process I/O |
| `reqwest` (rustls, json) | HTTP calls to the providers |
| `sqlx` (sqlite, runtime-tokio) | persistent metrics, breaker state, spend |
| `dashmap` | concurrent in-memory stats, breakers and cache |
| `prometheus`, `axum` | metrics registry and the `/metrics` endpoint |
| `tracing`, `tracing-subscriber` (env-filter, json) | structured logs |
| `serde`, `serde_json`, `toml`, `schemars` | config parsing, tool I/O, JSON Schemas for MCP |
| `async-trait` | the object-safe `Backend` trait |
| `sha2`, `hex` | prompt-cache keys |
| `rand` | retry jitter, mock failures |
| `futures` | bounded concurrency in the bench |
| `anyhow`, `thiserror` | error handling |
| dev: `wiremock`, `tempfile` | HTTP adapter tests, temporary databases |

Optional external services: a running [Ollama](https://ollama.com) server for the `ollama` backend, and API keys for the hosted providers.

## Limitations

- Single-turn text prompts only: no system prompts, tools or streaming.
- Pre-flight cost uses a chars/4 token estimate; the accounting afterwards uses the provider's reported usage.
- The budget cap is soft under concurrency (see the design decision above).
- The cache and rolling windows belong to each process; SQLite syncs them across restarts, not live.

## License

MIT. See [LICENSE](LICENSE).
