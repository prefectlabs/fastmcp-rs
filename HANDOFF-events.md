# Handoff: events (Rust workstream 27, the events extension)

Branch `events` in `~/src/github.com/prefectlabs/fastmcp-rs/.worktrees/events`,
from origin/main 191a305.  Crate: `crates/fastmcp-rs-events` (lib
`fastmcp_events`).  Delete this file before the work lands.

## Read first

- `~/tmp/fastmcp-ports/wave-brief.md`, then `~/tmp/fastmcp-ports/wave4-rs-brief.md`.
- parity-plan.md, sections "### 27" and "### Events (row 27)".
- `~/tmp/fastmcp-ports/review-go-events.md`: the Go findings, all carried
  into Rust from the start (masking, filters get the context and may
  fail, streams end on shutdown, clamped ms values, reader batches cut
  at the maximum with a gap, header mismatch = HTTP 400 / -32020, stream
  limits 100 per caller and 10,000 in total, webhook in-flight limits).
- `~/tmp/fastmcp-ports/parity-decisions.md`, the event stream limits entry.
- Python reference: fastmcp-events 4.2.8, installed under
  `~/.cache/uv/environments-v2/events-python-client-*/lib/python3.15/site-packages/fastmcp_events/`.
- Go reference: fastmcp-go commit 3083b04, `events/`.

## Done

- Core: `EventsExtension` (+ `EventsBuilder`), `EventType<T>` (emit,
  emit_event, reader, head, description, meta), `event` and
  `filtered_event` (filter is `Fn(&Context, T, &A) -> Result<Option<T>, BoxError>`),
  sources (`source`, `EventFeed`, leases and backoff, `run_sources`),
  `EventLog` trait and `MemoryLog`, `events/list`, `events/poll`,
  `events/stream` (push over the POST's SSE stream), header checks
  (Mcp-Name, Mcp-Param-*), error masking, stream limits.
- `RedisEventLog` behind feature `redis` (merged from branch
  `events-redis`, helper's work; Python's key layout; interop both ways).
  The Go port has no Redis log; Rust has one because the plan asks for it.
- Tests: unit tests in `src/*/tests.rs`, HTTP tests in `tests/http/`
  (one binary, `pub(crate)` helpers), Redis tests, interop.
- Interop with Python's client: `interop/events_python.py` +
  `tests/interop_python.rs` (ignored; added to the `just interop` recipe).

## Not done

1. **Webhooks.**  `src/webhooks/mod.rs` here is a stub.  The helper's
   branch `events-webhooks` (pushed to origin, worktree
   `.worktrees/events-webhooks`, based on 4932f34) holds the real
   `events/subscribe`, `events/unsubscribe`, delivery, HMAC signing, and
   tests.  Merge it: `git merge origin/events-webhooks`.  Expect conflicts
   in `src/extension.rs`, `src/lib.rs`, `Cargo.toml`; keep both sides.
   The stub's clippy warnings (`subscriber_context` unused, unused
   `self` in the stub, `needless_pass_by_value` on `identity`) should go
   away once webhooks use them; fix what remains.  Remove the
   `events-webhooks` and `events-redis` worktrees and branches afterward.
   `events-redis` already merged up to 9705f4c; its later commit 8d80889
   adds only its handoff notes (`HANDOFF-events-redis.md`).
2. **Coverage to 100%.**  Last run (before the newest tests):
   `bash scripts/with-redis.sh cargo llvm-cov nextest -p fastmcp-rs-events --all-features --locked --show-missing-lines`
   → `164 tests run: 164 passed, 2 skipped`, lines 97.90%.  Missing:
   - extension.rs 147-150, 553, 570 and registration.rs 173: webhooks,
     covered once the webhooks branch merges.
   - extension.rs 399 (end of `run_sources`): add a test that
     `run_sources` returns at once with no sources.
   - extension.rs 582 (end of `stop` when never started): call
     `ServerExtension::stop` on a fresh extension.
   - registration.rs 304 (the poll loop reading a second chunk of 500):
     emit 501 events and poll without `maxEvents`.
   - stream.rs 205 (`idle(...).await?`): `a_failed_wait_ends_the_stream_with_a_masked_error`
     in `tests/http/stream.rs` should reach it; check with a region
     report why it shows as missed.
3. **Docs.**  Not written yet: `docs/events.md` (doctested through a new
   `#[cfg(doctest)] mod doc_examples;` in the events crate, as
   `fastmcp-rs-auth/src/doc_examples.rs` does), a line in `docs/llms.txt`,
   a section in `skills/fastmcp-server/references/rust.md`, and a CHANGELOG
   entry under 0.1.0 Added.  The Redis helper's docs draft is in its
   report (summarized: `RedisEventLog::connect(url)`, `.name()`,
   `.max_events()`, keys `fastmcp-events:events:{type}`, no Cluster or
   Sentinel); the webhooks helper returns its own draft.  A Redis example
   in the page needs the `redis` feature in doctests, or `ignore`.
4. **Full checks**, none run yet on the whole tree: `just check`,
   `just conformance` (≥ 158, baseline OK), `just interop`, and
   `cargo nextest run` five times.  Run `just` with
   `PATH=$HOME/.cargo/bin:$PATH`; build only in this worktree's target/.

### The webhooks branch at handoff (82a5cac)

Its own notes are in `HANDOFF-events-webhooks.md` on that branch.  Its
last run, `cargo nextest run -p fastmcp-rs-events --all-features
--no-fail-fast -E 'test(/webhook|canonical|sign|deliver|subscribe|records|post/) | binary(webhooks)'`,
printed `114 tests run: 111 passed, 3 failed, 16 skipped`:

1. `signatures_match_python`: Python's third vector has a secret longer
   than the 24-64 byte check allows.
2. The retry-window test expects 7 attempts and counts 6; the helper says
   the test's arithmetic is wrong.
3. The untrusted-certificate test gets `connection_refused`, not
   `tls_error`: `post::failed` does not find the rustls error in
   reqwest's error chain.

Also left there: unit tests for `deliver` (sender limits) and `records`,
and coverage (never run).  Decide which principal both streams and
webhooks use: the webhook code has a Python-exact one (ASCII-escaped
JSON, as `json.dumps` writes it); `extension::principal` does not escape.
Pick the Python-exact one and use it for stream limits too.

## State of each check

- `cargo nextest run -p fastmcp-rs-events --no-fail-fast` → 138 passed
  (before the last two small test edits; rerun).
- `cargo clippy -p fastmcp-rs-events --all-targets --all-features --locked`
  → only the 4 webhook-stub warnings above.
- `cargo test -p fastmcp-rs-events --test interop_python --all-features --locked -- --ignored`
  → `3 passed` (list; subscribe by push; subscribe by poll).
- Redis helper: `cargo test --test interop_redis_python -- --ignored`
  → 2 passed; redis_log.rs 286/286 lines.
- Pre-commit on the handoff commit: see the commit itself.

## Known issues

- rmcp's SSE keep-alive waits on the wall clock (every 15 s), so a test
  under paused time that waits ≥ 15 s for a heartbeat takes real time.
  The heartbeat tests assert the granted `heartbeatMs` instead and wait
  only for a 2 s heartbeat (comment in `tests/http/stream.rs`).
- rmcp itself answers a request without `MCP-Protocol-Version` with 400
  -32020 before the extension sees it.
- Principal JSON: Python's `json.dumps` escapes non-ASCII, serde_json
  does not, so a principal with non-ASCII text differs in bytes.

## Public-API decisions

- Definitions return `Result<_, Error>` (duplicate names, empty names,
  non-object schemas, bad `x-mcp-header` annotations) rather than
  panicking.
- `EventsExtension::builder()` for options: `poll_interval` (floor 1 ms),
  `without_push`, `log`, `without_sources`, `stream_limits(per_caller,
  total)` with 0 meaning no limit, `webhooks`.
- `Poll.max_age` is `Option<Duration>` (fixes Go finding F8: zero means
  zero, not absent).
- Readers get `Context` by value; filters get `&Context` and are sync.
- Arguments with keys outside the schema are refused (as Python), unless
  the schema allows additional properties.
- `EventError` with public codes `NOT_FOUND` -32023, `FORBIDDEN` -32024,
  `RESOURCE_EXHAUSTED` -32025, `UNSUPPORTED` -32026,
  `CALLBACK_ENDPOINT_ERROR` -32027; any other error is masked
  ("Internal server error" in answers, "Internal error" in frames) and
  logged outside the request span.

## Departures from Python

- Timestamps are RFC 3339 with `Z`, not `+00:00` (Python reads both).
- `events/list` answers one page.
- Header checks run only over HTTP (in-memory requests have no headers).
- A stream ends with -32000 "The server is shutting down" on shutdown, so
  Python's client reconnects.
- A push that cannot be written in 10 s ends the stream (`PUSH_TIMEOUT`).
- Redis log: see the helper's list (fresh ID / now for records without
  them, foreign cursors read from `0-0`, a separate connection per wait).
