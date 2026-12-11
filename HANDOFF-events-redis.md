# Handoff: events Redis log (branch events-redis)

Branch events-redis, on top of the events core skeleton (4932f34).

## Done

- `RedisEventLog` in `crates/fastmcp-rs-events/src/redis_log.rs`, behind
  the crate's `redis` feature, implementing `EventLog`: `connect(url)`
  (eager), `new(redis::Client)` (lazy), `.name(..)`, `.max_events(..)`;
  `DEFAULT_REDIS_MAX_EVENTS` (10,000) and `DEFAULT_REDIS_NAME`
  (`fastmcp-events`).
- Python's key layout on a standalone Redis (docket `key()` is
  `{name}:{suffix}`): stream `{name}:events:{type}` with field `event`
  holding `{"data","event_id","timestamp","meta"}`, `XADD ... MAXLEN n`;
  positions `{name}:events-source:{source}`; leases
  `{name}:events-source-lease:{source}` (`SET NX PX`, renewed by holder).
  Gap logic from `XINFO STREAM` as Python's.
- Tests: `tests/redis_log.rs` (head, read, count/resume, trim gaps, foreign
  and ahead cursors, Python-written records, malformed entries, waits,
  positions, leases, lazy constructor, events/poll through the extension).
- Interop: `interop/events_redis_python.py` and
  `tests/interop_redis_python.rs` (ignored); Python writes, Rust reads, and
  back.  Added to `just interop`.
- justfile `_cov`: without Redis outside CI, also ignores
  `crates/fastmcp-rs-events/src/redis_log.rs`.

## Last check results

- `cargo fmt --all --check`: clean.
- `bash scripts/with-redis.sh cargo llvm-cov nextest -p fastmcp-rs-events
  --all-features --locked`: 44 passed, 2 skipped (ignored interop);
  `redis_log.rs` 286/286 lines, 100%.
- Interop (`--ignored`): 2 passed.
- `cargo clippy -p fastmcp-rs-events --all-targets --all-features -- -D
  warnings`: FAILS, but only on the core skeleton (not this branch's
  files): `subscriber_context` unused, `unused_async` in memory_log.rs,
  needless `fastmcp::http::` path in wire.rs, doc_markdown in lib.rs, and
  others.  This branch's files have no clippy warnings.

## Left

- Docs (docs/, skill, CHANGELOG) for the Redis log: a draft section is in
  the fork's report to the coordinator; not written into docs/.
- Merge into the events branch.

## Decisions and departures from Python

- Timestamps written RFC 3339 with `Z`; Python reads them.
- A stored record with no `event_id` or timestamp reads with a new ID and
  now (Record needs both; now keeps the age filter from dropping it).
- Each wait opens its own multiplexed connection with a response timeout
  of BLOCK + 1 s, since XREAD BLOCK would stall the shared connection and
  redis-rs's default response timeout is 500 ms.
- A cursor that is not a stream ID reads and waits from `0-0` (Python
  sends it to XREAD and gets a Redis error).
- No Docket: a URL or a `redis::Client`.  Cluster and Sentinel are not
  supported.

## Known bugs

None known in the Redis log.
