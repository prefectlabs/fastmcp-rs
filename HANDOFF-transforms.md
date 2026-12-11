# Handoff: workstream 21 (transforms), fastmcp-rs branch `transforms`

Base: origin/main 191a305.  Commits: `610b763 wip: transforms core` and the
handoff commit on top.  Brief: `~/tmp/fastmcp-ports/wave-brief.md`,
`wave4-rs-brief.md`, plan "### 21"; Go reference fastmcp-go 5f580b9 and
`review-go-transforms*.md` (all rounds).

## Read first

1. `crates/fastmcp-rs/src/transforms/mod.rs` (the `Transform` trait),
   `served.rs` (`Served<K>`, `Kind`), `chain.rs` (`Next`, panic guard),
   `server.rs` (the shared lookup), `provider.rs` (`Transformed`),
   `namespace.rs` (`Namespace` as a transform).
2. `docs/transforms.md` (user-facing description of the semantics).
3. `crates/fastmcp-rs/src/transforms/tests.rs` (core tests).

## Design (done, tested)

- `Transform` has list and lookup methods for tools, resources, templates,
  prompts; list methods take and return `Served<K>` (definition + handler +
  the component's own auth checks + origin), lookups get `Next` and return
  `Option<Served<K>>`.  No separate call method: the lookup's handler is
  what a call runs, so one lookup decides what a call, read, get, header
  check, completion, AuthMiddleware lookup and `ServerHandle::served_tool`
  reach.
- The layer below the transforms is the server as it answers without them
  (`tools::serve::listed`/`call_below`, `prompts::serve::listed`/
  `render_below`/`served_below`, `resources::serve::listed_resources`/
  `listed_templates`/`read_below`/`served_below`).  Without transforms
  every path is unchanged (each serve.rs branches on
  `transforms::server::transformed`).
- Own auth checks run before transforms (base filters) and after
  (`Served::allowed` on the transformed definition); `AuthMiddleware`
  layers run on the transformed definition for `ServerHandle::call_tool`.
- `Served::key()` is Python's `{kind}:{id}@{version}`;
  `name_before_transforms()` gives the name below (None for a transform's
  own component).  `ServerHandle::served_tool(name, ctx)` is the public
  shared lookup for the tasks/visibility/proxy workstreams.
- Header check: `providers/headers.rs::called_tool` resolves through the
  transforms on a transformed server; `auth/checks/header.rs::caller_tool`
  then answers only from that scope, so an old name or hidden tool answers
  as unknown.
- Errors and panics in a transform fail the request (lists error, lookups
  error -> request fails; AuthMiddleware/completion treat a failed lookup as
  not found).
- A renamed tool runs with its context named as the client called it, so a
  panic's masked text names the called tool (`run_as` in tools/serve.rs).
- Completion resolves prompt names and template URIs through the
  transforms (`completion/serve.rs::resolved`).

## Files touched outside `transforms/` (report to coordinator)

`tools/serve.rs`, `prompts/serve.rs`, `resources/serve.rs`,
`completion/serve.rs`, `providers/headers.rs`, `providers/mod.rs`
(`namespace` made `pub(crate)`), `providers/namespace.rs` (helpers made
`pub(crate)`), `auth/checks/header.rs`, `server/handle.rs` +
`server/mod.rs` (a `transforms` field), `server/lookup.rs` (doc),
`lib.rs`, `doc_examples.rs`, `docs/llms.txt`, CHANGELOG, skill reference.

## Helper work (uncommitted until this handoff commit, never compiled together)

Fork A (ToolTransform): `transforms/tool_transform.rs` + `tool_transform/
{args,shape,forward,tests}.rs`, `tests/transforms/tool_transform.rs`.
49 tests passed before a last clippy refactor (split `Shape::new` into
`new` + `redescribed()`; `ToolTransform::list_tools` returns
`std::future::ready`), which was never compiled.  API:
`ToolTransform::new(configs) -> Result<_, ToolTransformError>`
(DuplicateTarget, Argument); `ToolTransformConfig` builder (name, title,
description, tags, meta, annotations, output_schema, argument, function);
`ArgTransform` (name, description, default, default_factory, schema, hide,
required, examples); `Forward::call` / `call_raw`.  A config that cannot
apply hides the tool and logs once.  Its "Changing tools" doc section is
now in `docs/transforms.md` (doctests passed as temporary tests).

Fork B (as-tools, search): `transforms/as_tools.rs` + `as_tools/
{json,nested,prompts,resources}.rs`, `transforms/search.rs` + `search/
{catalog,proxy,regex,bm25,text}.rs`, `tests/transforms/as_tools.rs`;
`unicode-normalization` in root and crate Cargo.toml; regex `unicode`
feature turned on (needed for case-insensitive non-ASCII; confirm).
Last run: 85 tests, 67 passed, 17 failed (all wrong expectations in
`tests/transforms/as_tools.rs`, fixed but not rerun), 1 timeout (probably
`a_prompt_that_calls_its_own_tool_stops_at_the_nesting_limit`: drop or
make cheaper).  `tests/transforms/search.rs` is EMPTY but `main.rs` has
`mod search;`: write auth-hidden-not-searchable, search-hidden still
callable, app-only excluded, always_visible, max_results, NFKC over the
wire, mounted-child search, empty result.  API: `PromptsAsTools::new()`,
`ResourcesAsTools::new()`, `RegexSearch::new(SearchOptions)`,
`Bm25Search::new(SearchOptions)`, `SearchOptions` (max_results default 5,
always_visible, search_tool_name, call_tool_name).  Nested requests go
through middleware with own depth counter (32); suggests making
`Context::call` pub(crate) instead.  No docs sections yet for these.

Clippy, per fork A, fails in `as_tools/`, `search/`, `namespace.rs`
(unused_async on list_* methods: return `std::future::ready`), and
`tools/serve.rs`, `resources/serve.rs`.  A lib build had 19 errors at the
end; not triaged.

## Left to do

1. Make the tree compile, then `cargo clippy -p fastmcp-rs --all-targets
   --all-features -- -D warnings`, then `cargo nextest run -p fastmcp-rs
   --all-features --lib transforms:: --test transforms`.
2. Add docs sections "Prompts and resources as tools" and "Tool search" to `docs/transforms.md` (doctests), and add
   unicode-normalization to the CHANGELOG dependency sentence.
3. Coverage to 100% (`just cov`); last scoped run was in progress.
4. `just check`, `just conformance` (>= 158, baseline OK), five
   `cargo nextest run` repeats.  None of these ran yet.
5. Split `transforms/tests.rs` (~700 lines) into focused files.
6. Follow-ups outside this workstream: `UsageMiddleware` and
   `RetryMiddleware` look tools up with the sync `ServerHandle::get_tool`
   (registry names), so a renamed tool's usage reads as unknown and its
   retry hints are missed; they should use `served_tool`.

## Check state

- `cargo nextest run -p fastmcp-rs --all-features --lib transforms::tests`:
  22 passed (core tests), before the helpers' final edits.
- Scoped `cargo llvm-cov` run was stopped at handoff; no coverage numbers.
- `tests/transforms/main.rs` namespace smoke test passed earlier.
- `just check`, coverage, conformance, repeats: not run.

## Known gaps and departures

- A list-changed notification is filtered by the component as registered;
  a transform that hides a component by a tag it adds does not narrow who
  hears it changed (documented in docs/transforms.md).
- `call_below` still checks `AuthMiddleware` layers on the registered
  definition as well as the transformed one (stricter than Python: fails
  closed).
- No `Visibility`/`VersionFilter` (workstream 22).
- No `bm25` crate (own scorer to match Python's tokenizer) and no `search`
  feature, unlike the plan.
