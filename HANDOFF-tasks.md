# Handoff: workstream 24, background tasks (branch `tasks`)

Briefs: ~/tmp/fastmcp-ports/wave-brief.md, wave4-rs-brief.md, parity-plan.md "### 24".
Go reference: fastmcp-go 0d7e280 `tasks/`; reviews review-go-tasks*.md.

## Done

- Core (outside Owns; report to coordinator):
  - `crates/fastmcp-rs/src/tools/task.rs`: `TaskMode` (Forbidden default /
    Optional / Required) and `TaskConfig` (mode, poll interval 5 s);
    `Tool::task(impl Into<TaskConfig>)` (bool and TaskMode convert).
  - `Provider::tool_task_config` (default forbidden, fail-closed); Namespace,
    Renamed, and Mounted forward it (Mounted asks the child's `find_tool`).
  - `ServerHandle::find_tool(name, ctx) -> Option<FoundTool>` (hidden =
    None, same route as dispatch); `FoundTool::argument_problem`;
    `ServerHandle::answer_tool_call(params, ctx)` (runs as the snapshot's
    caller, so a leg reads fresh state and checks).
  - Freeze-time `check_tasks`: a server (or a mounted child) with a task
    tool and no tasks extension does not serve.
  - `ContextSink::request_state_ttl()` (default None) so task input rounds
    last as long as the task's TTL.
  - `impl PartialEq/Eq for ServerHandle` (same server).
- Macro crate: `#[tool(task)]` and `#[tool(task = EXPR)]`, with 3 tests.
- `crates/fastmcp-rs-tasks` (lib `fastmcp_tasks`): `TasksExtension` on
  docket-rs. Files: extension.rs (builder, env vars, interceptor, start/stop
  worker, limits error), store.rs (Redis hash record + Lua CREATE with
  limits and WRITE with version check; `Store::change` retry), leg.rs
  (docket task `fastmcp.tasks.leg`, runs `answer_tool_call` on a detached
  ctx, parks on input_required), methods.rs (tasks/get, update, cancel),
  ids.rs (task id, input keys, keyspace, Python-style iso time).
- Tests in `crates/fastmcp-rs-tasks/tests/`: calls, polling, input, limits
  (incl. Mcp-Param mismatch over HTTP leaves no task), mounts, lifespan.
  `cargo test -p fastmcp-rs-tasks --tests`: all pass (10 unit + 13 + 5 + 7
  + 3 + 7 + 8).
- Conformance fixtures (uncommitted before this handoff commit, not yet
  built): `conformance/src/bin/server/tasks.rs` + wiring in server.rs +
  `fastmcp-rs-tasks` path dep in conformance/Cargo.toml.

## Left (next steps, in order)

1. Build the conformance server (`cargo build -p fastmcp-rs-conformance
   --bin server`) and fix any macro issues in server/tasks.rs (e.g. a
   `#[tool]` returning `Result<String, ProtocolError>`, `Option<f64>` args).
2. `just conformance`; baseline was "Total: 158 passed, 31 failed". Add
   `conformance/tasks-expected-failures.yml` (tasks-mrtr-composition, as
   Go did) if the script needs it; update expected-failures.yml.
3. `just cov` (was interrupted, never finished). Expect gaps in:
   store.rs fault paths (`store_failed`, record decode failure, `change`
   exhausting 32 attempts -> test with a record lacking `version`),
   leg::enqueue failure (inject WRONGTYPE on `{docket}:stream`),
   extension `from_env` (add a unit test with a fake `var` fn),
   ids are covered. Core: tests for `find_tool`, `answer_tool_call`,
   `check_tasks`, `tool_task_config` forwarding, `FoundTool::argument_problem`,
   `ServerHandle` Eq, `ContextSink::request_state_ttl` default.
4. `cargo clippy --workspace --all-targets --all-features` and fix.
5. Interop: interop/tasks_python_client.py (fastmcp==4.2.8,
   fastmcp-tasks==4.2.8) + `#[ignore]` test, add to `just interop`.
6. Docs: docs/tasks.md (+ doc_examples.rs, llms.txt), docs/tools.md,
   skills/fastmcp-server/references/rust.md, CHANGELOG unreleased, crate
   README. Remove nothing else.
7. `just check`, 5x `cargo nextest run`, wip commits, report.

## Checks state

- `cargo test -p fastmcp-rs-tasks --tests`: pass (last run).
- `cargo test -p fastmcp-rs-macros task`: 3 passed.
- `cargo build -p fastmcp-rs --all-features`: clean.
- `just cov`: interrupted, no result. clippy, fmt-check, conformance,
  interop, nextest x5: not run yet. `cargo fmt --all` was run before the
  first wip commit.

## Decisions (report these)

- Config lives on the tool (Python shape), not on the extension (Go).
- No `execution.taskSupport` in tools/list: rmcp's `Tool` has no field,
  and Python 4.2.8 over HTTP sends none (probe ~/tmp/ws24rs/py/list.py).
  Departs from Go and from the coordinator's ask.
- Providers default to forbidden; proxies keep the default.
- A `Claimed` marker in the ctx stops a mounted child's tasks extension
  from making a second task; only the outermost server's extension decides.
- rmcp already refuses tasks/* from a client that did not declare the
  extension (-32021, message "Missing required client capability", not
  Python's text) and checks Mcp-Name vs taskId and Mcp-Param headers
  before dispatch, so the crate has no own checks for those.
- Limits: 1000 server / 100 per caller, -32000 "Too many background
  tasks on this server|for this caller: it holds N, ...". Caller keyspace
  `anon` or `auth:{quote(client_id)}|{quote(subject)}`.
- A tool error completes the task with an isError result; a protocol
  error fails it with the error; a tool panic completes with the masked
  isError result, as a direct call does. A leg cut short by stop: failed,
  -32603 "The task stopped before it finished."
- Record is stored unencrypted (Python can encrypt). Defaults read
  FASTMCP_DOCKET_URL/NAME/WORKER_NAME/CONCURRENCY/EXECUTION_TTL.
- redis 1.7.1 is a direct dep of the tasks crate (not workspace) to
  avoid touching root Cargo.toml; Cargo.lock changed (coordinator merges).

## Read first

crates/fastmcp-rs-tasks/src/{extension,store,leg,methods}.rs,
crates/fastmcp-rs/src/tools/serve.rs (find_tool, answer_tool_call),
crates/fastmcp-rs/src/server/handle.rs (check_tasks).
Scratch: ~/tmp/ws24rs (TMPDIR t.AxJK; delete before reporting).
