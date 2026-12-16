# Design: mcp-inference-router

Status: implemented (v0.1.0). The [README](../README.md) describes what the
router does and how to run it. This document records why it is built this
way, which alternatives were rejected, how it fails, and what is still open.

## 1. Problem

An agent in Claude Code or Cursor often needs a side completion: summarise a
file, draft a commit message, answer a quick question. Hard-coding one
provider for this means:

- paying premium prices for work a free local model can do;
- failing whenever that provider has an outage or rate-limits;
- not knowing what was spent, or on what.

The router is a single MCP tool, `route_completion`, that picks a backend per
request from cost, observed latency and observed reliability. It survives
provider failures and enforces a daily budget.

## 2. Goals and non-goals

**Goals**

1. One tool call in, one completion out. The agent never names a provider.
2. Never fail a request while some backend could still serve it.
3. Prefer cheap and fast backends, and stop sending traffic to unreliable ones.
4. Hard per-request limits (`max_cost`, `max_latency_ms`) and a daily budget.
5. Routing decisions that can be explained: every response lists the
   attempts made, and `list_backends` shows each score and its inputs.
6. State that survives the frequent restarts MCP clients cause.

**Non-goals (for v0.1)**

- Streaming, tool use, system prompts or multi-turn conversations.
- Being a shared gateway for a team. This is a per-developer process.
- Semantic or quality-aware routing. The router does not judge answers.
- Exact budget enforcement under concurrency (see §5.7).

## 3. Constraints that shaped the design

- **MCP stdio servers are short-lived.** Clients start one per window or
  project, restart it on config changes, and kill it on exit. Anything kept
  only in memory is lost often.
- **stdout is the protocol channel.** All logging goes to stderr, and nothing
  else may write to stdout.
- **Several copies can run at once** (Claude Code and Cursor open together),
  pointing at the same config and database.
- **The hot path is dominated by provider latency** (hundreds of ms to tens of
  seconds), so router overhead only has to be small next to that. It does not
  have to be zero.

## 4. Request flow

```
cache ─hit──────────────────────────────────────────────▶ return (cost 0)
  │miss
  ▼
eligible = enabled ∧ configured ∧ tier allowed ∧ breaker available ∧ within max_cost/max_latency
  │ (none → NoCandidates, with a reason per backend)
  ▼
affordable = eligible ∧ est_cost ≤ budget remaining
  │ (none → reject, or re-select over downgrade_tiers)
  ▼
rank by score, append downgrade tiers as fallbacks under budget pressure
  ▼
for each backend: up to max_attempts tries (retry transient, stop on permanent)
  ▼
record every attempt → in-memory window + breaker → async SQLite write
```

## 5. Decisions

### 5.1 MCP tool, not an OpenAI-compatible HTTP proxy

*Alternative:* run a gateway such as LiteLLM and point clients at it.

*Chosen:* an MCP server. Agents call it like any other tool, with intent-level
arguments (`task_type`, `max_cost`) rather than a model name. Each call
returns its routing explanation (attempts, failovers, chosen tier), so the
agent can reason about cost. Nothing has to be deployed. The client starts the
binary itself.

*Cost:* only MCP clients can use it. The `Router` type has no MCP dependency,
so an HTTP front end could be added without touching routing.

### 5.2 A weighted linear score

```
score = w_cost · est_cost_usd + w_latency · p95_ms + w_errors · error_rate
```

*Alternatives considered:*

- **Lexicographic ordering** (cheapest first, then fastest). Simple, but it
  cannot express "pay a little more to avoid a backend failing 30% of the
  time".
- **Multi-armed bandit** (e.g. Thompson sampling over success and latency).
  It explores on its own (see §7.1), but is harder to explain and to test
  deterministically, and it needs a reward function that still mixes cost and
  latency.
- **Learned model.** There is no labelled data, and it would add a lot of
  complexity for no clear gain.

*Chosen:* a linear score. Each weight is also a unit conversion: the defaults
make $0.001 ≈ 1 s of p95 ≈ 20% errors, so the trade-offs can be read straight
from the config. Ranking is deterministic, with ties broken by config order,
which keeps tests exact.

*Consequence:* because error rate is part of the score, a degrading backend
loses traffic gradually, before its breaker trips.

### 5.3 What the latency signal measures

p50 and p95 are computed over **successful calls only**, and the error rate
over all calls. An earlier version took percentiles over every call. Against
real providers, a backend with a missing key or a refused connection fails in
under a millisecond, which pulled its p95 toward zero and made the broken
backend look like the fastest one. The mock-based tests had not caught this,
and the first live run did. Before any successful sample exists, the
backend's configured `expected_latency_ms` is used as a prior.

Backends with a missing API key are excluded at selection time
(`configured: false`) rather than tried and counted as errors, so a missing
key does not pollute the statistics.

### 5.4 Circuit breaker and score together

The score handles slow degradation, and the breaker handles hard outages. A
backend that times out at 30 s would otherwise cost every request a timeout
before failover, until enough samples raised its error rate. After
`failure_threshold` consecutive failures the breaker opens and the backend is
skipped entirely. After `open_ms` it admits `half_open_max_calls` probes, and
`success_threshold` successes close it.

Breaker time is **wall-clock unix milliseconds** passed in as an argument,
not `Instant`. This makes the state machine deterministic in unit tests, and
lets a breaker restored by a new process know when its cool-down ends.

### 5.5 Transient vs. permanent errors

| Class | Examples | Action |
|---|---|---|
| Transient | timeout, connection error, HTTP 429, 5xx | retry the same backend with backoff, then fall back |
| Permanent | 400, 401/403, 404 (unknown or retired model), missing key, empty completion | fall back immediately, without retrying |

Retrying a 401 only burns latency. An empty completion is permanent because
reasoning models such as `gpt-oss` can spend the whole `max_tokens` on hidden
reasoning (`finish_reason: "length"`), and the same request would get the same
result on a retry. Before this rule, the router returned the empty string as a
success and cached it. Testing against real Groq caught it. Backoff is exponential with equal jitter
(half the capped delay fixed, half random), so retries never fire instantly
but still spread out. An outer `tokio::time::timeout` slightly longer than the
call's own timeout guards against an adapter that ignores its deadline.

### 5.6 Persistence: in-memory hot path, SQLite write-behind

*Alternatives:*

- **Memory only.** Every restart forgets the p95s and error rates, closes
  open breakers (sending a burst of requests into a known outage), and
  resets the daily spend, which would make the budget meaningless.
- **Read and write SQLite on every request.** Correct across processes, but
  it puts disk I/O and lock contention on the hot path.
- **Redis or another server.** Correct and shared, but it adds a dependency
  that a single developer's tool should not need.

*Chosen:* `DashMap`s for rolling windows and breakers, so scoring does no I/O.
Every attempt, breaker change and spend update goes to a background writer
task over a channel. On startup the router reloads the last `metrics_window`
samples per backend, the totals, the breaker snapshots and today's spend.
SQLite runs in WAL mode with a busy timeout, so several processes can share
one file. Raw samples older than 7 days are pruned, while totals and daily
spend are kept.

*Trade-off:* processes running at the same time see each other's updates only
after a restart (eventual consistency). For routing heuristics that is
acceptable.

### 5.7 A soft budget

The budget check uses the *estimated* cost (prompt chars / 4 input tokens,
plus `max_tokens` output tokens). The spend recorded afterwards uses the
provider's reported usage. Concurrent requests can each pass the check
before any of them records its spend, so the cap can be overshot by up to
the cost of the requests in flight. The benchmark shows this: $0.0498 of a
$0.05 cap with 25 requests in flight.

Exact enforcement would need an atomic reservation before each call and a
reconciliation afterwards, plus a shared store if several processes are
running. That is the right design for a shared gateway and unnecessary
complexity for this one. Zero-cost backends are always affordable, so
`on_exceeded = "downgrade"` can keep serving from local models after the cap
is reached.

### 5.8 Exact-match cache

The key is a SHA-256 of `(task_type, max_tokens, prompt)`, with a TTL and a
size cap. A semantic cache (embedding similarity) would get more hits, but it
needs an embedding model on the hot path and can return an answer to a
different question. Agents often repeat identical calls within a session,
which an exact-match cache serves safely.

### 5.9 Structured output: repair before failover

A `response_schema` turns "the backend answered" into "the backend answered
with JSON that validates". A reply that fails validation is a failure for
that backend: it counts against the error rate, but not towards the breaker,
because the backend is reachable and only its output is wrong. Opening the
breaker would take a working backend out of rotation for a formatting slip.

What to do next has three options:

| Option | Calls | Typical cost | When it wins |
|---|---|---|---|
| Fail over at once | invalid reply + full request on the next backend | the next backend is usually the pricier tier, at full prompt length | the model can't do the task at all |
| Retry the same prompt | invalid reply + the same request again | cheap, but the same prompt tends to give the same mistake | rarely: sampling noise only |
| **Repair** (chosen) | invalid reply + one call with the prompt, the bad reply and the validator's errors | same cheap backend; the input is longer (the reply is quoted back), the output is the same size | the model got the task mostly right and one field wrong, which is the common case for extraction |

The repair prompt names the failing fields ("fix only these fields and keep
every other field as it was"), so a model that got nine fields right is not
invited to change them. The quoted reply is capped at 4,000 characters, so a
runaway reply can't make the repair cost more than the original.

`repair_attempts` defaults to 1 and is capped at 3. Every repair re-sends the
whole prompt plus a quoted reply, so the input grows with each round. If a
model fails a schema twice it is unlikely to pass on the third try, and at
that point the next backend is the better bet. A repair that fails (invalid
again, or a transport error) falls back straight away, without the transport
retry loop: the backend has had its chance.

Everything is billed. An invalid reply costs what the provider charges for
it, so it is added to the daily budget and the tenant at once, and the
response's `cost_usd` is the sum over every attempt. Before this change,
`cost_usd` counted only the reply returned, so it under-reported every
request that had an invalid reply on the way.

The trade-off is latency: a repair adds one round trip to the same backend
before a failover would have started. For a cheap, fast backend that is
usually still quicker than the pricier backend's full call, but a caller with
a tight `max_latency_ms` and an expensive budget might prefer to fail over.
`repair_attempts = 0` gives that behaviour.

### 5.10 Decisions as resources, not just tool output

Every `route_completion` result already says what happened (attempts,
failovers, cost). But a tool result belongs to one turn of one conversation:
once it scrolls away, "why did this go to economy?" can't be answered. MCP
resources are the right shape for state a client reads *later*: they have
stable URIs, the user can attach them (`@` in Claude Code), and a client can
subscribe to them. So each request's explanation is stored and served as
`router://decisions/{request_id}`, with `router://decisions/latest` as a fixed
URI for the common case.

*Alternatives:* a `get_decision` tool (works, but a tool call is an action
the model takes, while a resource is context the user or client attaches);
logs only (unreadable over MCP).

*What is stored:* the ranking with scores, every exclusion with its reason,
every attempt and the cost, as one JSON row per request in SQLite, pruned to
`server.decisions_keep` (500). Rejected requests are stored too. Only a
120-character prompt preview is kept, and no response text: prompts may hold
a candidate's personal details, and the explanation doesn't need them.

*Ids:* request ids used to start at 1 in every process. With ids naming
stored rows, that would have overwritten the previous process's decisions
(and made `router://decisions/3` mean different things on either side of a
restart). The router now starts after the highest id in the database. Two
processes sharing one database (§5.6) can still both take the same next id;
the later write wins. Keying by a random id would fix that, at the cost of
ids nobody can read out on a call.

*Subscriptions:* `router://backends` changes when a breaker changes state,
and `router://metrics` and `router://decisions/latest` after every request;
the server sends `notifications/resources/updated` for whichever of those the
client subscribed to. A past decision never changes, so the templates are not
subscribable.

## 6. Failure modes

| Failure | Detection | Behaviour |
|---|---|---|
| Provider outage | consecutive failures | retries, then failover; the breaker opens and the backend is skipped until a probe succeeds |
| Provider degrading (slow or flaky) | p95 and error rate in the rolling window | the score drops gradually, so traffic shifts before the breaker trips |
| Rate limiting (429) | status code | treated as transient: backoff, retry, fall back |
| Bad key, unknown model | 401/403/404 | treated as permanent: fall back with no retry; the error is visible in `attempts` |
| Key not set | at startup | backend excluded (`configured: false`), not counted as an error |
| Adapter hangs past its timeout | outer timeout | reported as transient "deadline exceeded" |
| All backends fail | — | MCP error listing every attempt and every exclusion reason |
| Daily budget spent | estimated cost vs. remaining | reject, or downgrade to cheaper tiers |
| Process restart | — | windows, totals, breakers and spend reloaded from SQLite; the cache starts empty |
| Second process on the same machine | port already bound | `/metrics` disabled in that process (warning logged); routing unaffected |
| SQLite write fails | writer task logs it | request still succeeds; only durability is lost |
| Reply breaks `response_schema` | JSON extraction + schema validation | one repair call on the same backend with the errors; then failover. Error rate rises, breaker untouched |

## 7. Open issues

### 7.1 No exploration: a recovered backend can stay starved

The rolling window counts samples and does not decay over time. A backend
whose window is full of errors scores badly, so it is only tried when
everything ranked above it fails, and its window then rarely gets fresh
samples. After the outage ends it can stay at the bottom of the ranking
indefinitely, and across restarts too, because windows are reloaded from
SQLite. `tests/live_router.rs` shows the mechanism: after a restart, the
backend with a 100% error rate is no longer tried at all.

Options, roughly in order of cost:

1. **Time decay.** Ignore or down-weight samples older than some age, so a
   stale error rate fades.
2. **Exploration probes.** Send a small share of traffic (or one request every
   N minutes) to the best-scoring backend that has not been tried recently.
3. **Bandit selection** (§5.2), which builds exploration into the policy.

Option 1 is the likely next step, because it keeps ranking deterministic.

### 7.2 Concurrent identical requests are not coalesced

Two identical prompts that arrive together both miss the cache and both call
a provider. A single-flight map keyed by the cache key would coalesce them.

### 7.3 Cost estimation is coarse

Chars / 4 is a rough estimate across languages and code. Calling each
provider's tokenizer would make `max_cost` filtering tighter, at the cost of
extra dependencies.

### 7.4 Request-caused failures count against the backend

An empty completion caused by a too-small `max_tokens` is recorded as a
backend error. It raises that backend's error rate and moves its breaker
toward opening, even though the backend is healthy. The tokens it billed are
also not added to the spend, because failed attempts are recorded at $0.
Separating "the request was bad for this backend" from "the backend is
unhealthy", and charging the reported usage on such failures, would fix both.

### 7.5 OpenAI and Anthropic not yet verified against real keys

Groq is verified with a real key: single calls, failover after a real 404,
breaker, budget downgrade and restart. The OpenAI-compatible adapter is also
verified against a real server (Ollama's `/v1`, in CI). The Anthropic adapter
and OpenAI's own endpoint are verified only against recorded wire formats
until the `Live providers` workflow runs with those keys.

### 7.6 Subscriptions use the legacy mechanism

Resource subscriptions use `resources/subscribe` and
`notifications/resources/updated`, which is what clients on protocol versions
up to 2025-11-25 speak. Protocol 2026-07-28 replaces them with a single
long-lived `subscriptions/listen` request (rmcp 3.12 marks `subscribe` and
`unsubscribe` deprecated, and exposes `accepted_subscription_filter` plus
`listen` instead). Supporting both means implementing `listen` and sending
updates through its subscription sink. It is not done yet: no client used
with this server speaks 2026-07-28 today.

## 8. Testing strategy

| Layer | What it covers | Runs |
|---|---|---|
| Unit (47) | breaker state machine, scoring, percentiles, cache, budget rollover, SQLite round-trip, config validation, JSON extraction and validation, repair prompts, mock modes | every push |
| `tests/failover.rs` (23) | scripted mock outages: failover, retry vs. no-retry, breaker cycle, budget, cache, restart persistence (including request ids and decisions), invalid output, repair vs. failover cost, tenants, batches, chaos | every push |
| `tests/http_backends.rs` (6) | each adapter's wire format, status-code classification and empty completions against `wiremock` | every push |
| `tests/mcp_stdio.rs` (6) | the real binary over MCP JSON-RPC on stdio: capabilities, tools, annotations and `outputSchema` checks, resources, subscriptions, prompts | every push |
| `tests/live_router.rs` (1) | full router over real HTTP: a real 404 handled as permanent and failed over, the OpenAI adapter against a real server, cache hit, state reloaded from SQLite after a restart | CI, against Ollama installed on the runner |
| `tests/live.rs` (4) | one real call per provider (OpenAI, Anthropic, Groq, Ollama) | Ollama in CI; hosted providers weekly and on demand with repository secrets |
| `bench/` | 500 mixed requests over four mocks with outages and a budget | full run locally; a 200-request smoke run in CI |

Mocks make the failure paths deterministic. The live tests exist because the
mocks once agreed with a wrong assumption (§5.3), and only a real server
showed it.

CI also runs `rustfmt`, `clippy -D warnings`, tests on Linux and macOS, and a
build on the declared minimum Rust version (1.89).
