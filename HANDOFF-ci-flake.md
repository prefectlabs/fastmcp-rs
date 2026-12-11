# Handoff: CI disk space and the transport/http.rs coverage flake

Branch `ci-flake`, from origin/main 191a305.  Delete this file before the
real commit.

## 1. Disk space (done)

`.github/workflows/ci.yml` now has the coverage job's "Free disk space" step
in two more jobs:

- `test`, with `if: runner.os == 'Linux'`, because the job is a matrix over
  ubuntu, macOS and Windows.
- `interop`, which compiles fastmcp-rs and four companion crates with all
  features and debug info, test binaries included.

`actionlint` passes.  These jobs did not get the step, because none of them
compiles and links the workspace's test binaries: `msrv` and `features`
(cargo check and cargo hack check), `doc` (cargo doc --no-deps), and
`conformance` (one binary).  For scale, a local full test build is
16-18 GB in `target/debug`.

## 2. Coverage flake (cause found, fix half done)

### Which region missed, and why

The flaky CI run (`~/tmp/fastmcp-ports/ci/rs-otel-probe-failed.log`) had
two extra missed regions compared with passing runs:

- `fastmcp-rs/src/transport/http.rs`: 320 regions with 11 missed (normally
  10), and 274 lines with 1 missed (normally 0).
- `fastmcp-rs-testserver/src/main.rs`: 23 regions with 3 missed (normally 2).

These are reproduced exactly by running coverage without the two
signal tests:

    cargo llvm-cov nextest --workspace --all-features --locked \
      --ignore-filename-regex '(crates/fastmcp-rs-macros/src/lib\.rs|examples/|conformance/)' \
      -E 'not test(/stops_the_server_cleanly/)'

That run gives http.rs 320/11 regions and 274/1 lines missed, testserver
main.rs 23/3, and TOTAL 1 missed line.  The baseline `just cov` run, with the
two tests included, passed at 100% lines.

So the flaky line is in `run_http`, reached only when `serve_http` returns
after a signal inside the testserver subprocess.  It is line 412
(`self.serve_http(listener, config, stop_signal()?).await`, the part after
the await) or line 413 (the closing brace).  The `--show-missing-lines`
list did not print in that run, so which of the two is not yet confirmed.
To confirm, run the command above with `--lcov` or `--json` and look at
lines 412 and 413.

The cause is a race in `crates/fastmcp-rs-testserver/tests/signals.rs`
(`stopped_by`):

1. The test sends SIGINT or SIGTERM with `kill`, then calls
   `child.wait()`.
2. tokio's `Child::wait` drops the child's stdin before it waits
   (tokio-1.54.1 `src/process/mod.rs:1382`).
3. The testserver's `main` runs
   `select! { served = mcp.run() => served, () = stdin_closed() => Ok(()) }`.
   A signal makes `run()` return through `run_http`.  A closed stdin
   instead drops the `run()` future while `serve_http` is still shutting
   down.
4. Locally the signal path always wins: `served` ran twice and the stdin
   arm once (once is the matrix test).  On a loaded CI runner the stdin
   EOF sometimes wins.  The code after `serve_http` returns in `run_http`
   then never runs in any process, and the testserver's `served` arm is
   missed too.

When the stdin arm wins, the test still passes, because both arms exit 0.
So the test does not prove that the signal stopped the server.

### What is in this commit

`tests/signals.rs` takes `child.stdin` before calling `wait` and drops it
only after the child exits.  The wait has a 10-second
`tokio::time::timeout`, and the `time` feature is added to the testserver's
tokio dev-dependency.  This is the failing-test half of the fix, and it was
not run.

### What is left

With stdin held open, the current testserver will most likely hang at exit.
Its `stdin_closed` uses `tokio::io::stdin`, whose blocking read runs on
tokio's blocking pool and cannot be cancelled, and the runtime waits for
that pool when it shuts down.  The test should then fail at its 10-second
timeout.  The planned fix, in `crates/fastmcp-rs-testserver/src/main.rs`:

- Read stdin to EOF on a `std::thread::spawn` thread, which does not hold
  up process exit, and signal a `tokio::sync::oneshot` when it ends.
  `stdin_closed` awaits the receiver.
- In the testserver's Cargo.toml, replace the tokio features `io-std` and
  `io-util` with `sync`, once nothing else in `main.rs` uses them.
- Update `main.rs`'s module doc: over HTTP it returns when the test closes
  stdin or when a signal stops `run_http`.

Then:

1. Run the signals test before and after the `main.rs` change.
2. Run `just cov` 5 times (`PATH=$HOME/.cargo/bin:$PATH`, `CARGO_INCREMENTAL=0`,
   `CARGO_TARGET_DIR` set to the worktree's target, through
   `scripts/with-redis.sh`).  Check that http.rs stays at 274/0 lines missed
   and testserver main.rs at 2 regions missed.
3. Run `just check` once.

The matrix test's HTTP case still closes stdin to stop the server, and it
keeps working with the thread-based reader.

## State

- Baseline `just cov` on 191a305 passed (TOTAL 31404 lines, 0 missed).
- `target/` in this worktree holds about 5 GB under `llvm-cov-target`, plus
  a partial `debug` build.  Delete it when done.
- Scratch output (lcov, json, and logs) is in
  `/home/chris/tmp/claude-1000/-home-chris-src-github-com-prefectlabs/1c123e01-9cdf-4fa7-9092-b2311fa9842d/scratchpad/`.
- No background processes are left running.
