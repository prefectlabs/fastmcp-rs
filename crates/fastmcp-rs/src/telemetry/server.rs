//! A server's spans: one of kind `server` for each request, opened before
//! the middleware, and the route step at the end of the middleware chain,
//! which renames it after the component the request reaches, or records a
//! request inside another in a span of kind `internal`.

use std::{
    panic::AssertUnwindSafe,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use futures::FutureExt;
use tracing::{Instrument, field::Empty};

use super::{Failure, Hooks, TOOL_ERROR};
use crate::{
    Context, ProtocolError, ServerHandle,
    context::Incoming,
    middleware::{Hooked, RequestError, Subject},
    protocol::NumberOrString,
    server::dispatch::panicked,
};

/// The span of the request a context serves, which its route claims.
/// Clones share the request's span.
#[derive(Clone)]
pub(crate) struct RequestTrace(Arc<Trace>);

struct Trace {
    span: tracing::Span,
    hooks: Hooks,
    /// Set while a [`Claim`] on the span lives, so that a request inside
    /// the route that holds it records a span of its own.
    claimed: AtomicBool,
}

/// A route's hold on its request's span.  Dropping it, when the route ends
/// or a middleware drops the route, lets the next route of the request
/// claim the span, as the `finally` in Python `FastMCP`'s `server_span`
/// does, so a retry renames the request's span instead of recording a span
/// inside it.
struct Claim(RequestTrace);

impl Claim {
    /// Claims `trace`'s span, unless a route holds it.
    fn take(trace: &RequestTrace) -> Option<Self> {
        let claimed = &trace.0.claimed;
        let free = claimed.compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed);
        free.ok().map(|_| Self(trace.clone()))
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.0.0.claimed.store(false, Ordering::Relaxed);
    }
}

impl RequestTrace {
    /// Opens the span of the request `ctx` serves, lets each hook see it,
    /// and stores it in `ctx` for the route.
    pub(crate) fn start(ctx: &Context) -> Self {
        let span = request_span(ctx.method(), &ctx.server().name());
        request_attributes(&span, ctx);
        let hooks = ctx.server().read().telemetry.clone();
        for hook in hooks.iter() {
            hook.request_span(&span, ctx);
        }
        let trace = Self(Arc::new(Trace {
            span,
            hooks,
            claimed: AtomicBool::new(false),
        }));
        ctx.insert(trace.clone());
        trace
    }

    pub(crate) fn span(&self) -> tracing::Span {
        self.0.span.clone()
    }

    /// Records how the request ended, as the client receives it: `error`,
    /// the JSON-RPC error it gets, or else `tool`, the text of a tool's
    /// failure that reaches it as a result.
    pub(crate) fn finish(&self, error: Option<&ProtocolError>, tool: Option<String>) {
        let failure = match (error, tool) {
            (Some(error), _) => Failure::protocol(error),
            (None, Some(text)) => Failure::new(TOOL_ERROR, text),
            (None, None) => return,
        };
        failure.record(&self.0.span, &self.0.hooks);
    }
}

/// The text a tool's failure shows the client, which a server that masks
/// error details hides, or `None` when the error is a JSON-RPC error,
/// which the client receives as one.
pub(crate) fn tool_failure(error: Option<&RequestError>, mask: bool, name: &str) -> Option<String> {
    error?.shown(Subject::Tool, mask, name).ok()
}

/// The span of a request: its name is the method's until the request
/// reaches a component.
fn request_span(method: &str, server: &str) -> tracing::Span {
    tracing::info_span!(target: super::TARGET, "request", otel.name = method, otel.kind = "server", otel.status_code = Empty, otel.status_description = Empty, fastmcp.span.seam = true, mcp.method.name = method, fastmcp.server.name = server, mcp.protocol.version = Empty, jsonrpc.request.id = Empty, network.transport = Empty, network.protocol.name = Empty, network.protocol.version = Empty, enduser.id = Empty, enduser.scope = Empty, fastmcp.component.type = Empty, fastmcp.component.key = Empty, mcp.resource.uri = Empty, gen_ai.tool.name = Empty, gen_ai.operation.name = Empty, gen_ai.prompt.name = Empty, fastmcp.provider.type = Empty, fastmcp.delegate.original_name = Empty, fastmcp.delegate.original_uri = Empty, fastmcp.delegate.original_uri_template = Empty, error.type = Empty, rpc.response.status_code = Empty)
}

/// The span of a request inside another, or of a route that runs outside
/// its request's span, with the kind `kind`.
fn route_span(kind: &str, name: &str, method: &str, server: &str) -> tracing::Span {
    tracing::info_span!(target: super::TARGET, "request", otel.name = name, otel.kind = kind, otel.status_code = Empty, otel.status_description = Empty, mcp.method.name = method, fastmcp.server.name = server, mcp.protocol.version = Empty, jsonrpc.request.id = Empty, network.transport = Empty, network.protocol.name = Empty, network.protocol.version = Empty, enduser.id = Empty, enduser.scope = Empty, fastmcp.component.type = Empty, fastmcp.component.key = Empty, mcp.resource.uri = Empty, gen_ai.tool.name = Empty, gen_ai.operation.name = Empty, gen_ai.prompt.name = Empty, fastmcp.provider.type = Empty, fastmcp.delegate.original_name = Empty, fastmcp.delegate.original_uri = Empty, fastmcp.delegate.original_uri_template = Empty, error.type = Empty, rpc.response.status_code = Empty)
}

/// Records the attributes every server span of the request in `ctx` has:
/// its protocol version, its ID, its transport, and its user.
fn request_attributes(span: &tracing::Span, ctx: &Context) {
    span.record("mcp.protocol.version", ctx.protocol_version().as_str());
    match ctx.request_id() {
        NumberOrString::Number(id) => span.record("jsonrpc.request.id", id),
        NumberOrString::String(id) => span.record("jsonrpc.request.id", &*id),
    };
    network_attributes(span, ctx);
    if let Some(token) = ctx.access_token() {
        // Python takes the subject, or the client ID when the subject is
        // missing or empty.
        let subject = token
            .subject
            .as_deref()
            .filter(|subject| !subject.is_empty());
        let user = subject.unwrap_or(&token.client_id);
        if !user.is_empty() {
            span.record("enduser.id", user);
        }
        if !token.scopes.is_empty() {
            span.record("enduser.scope", token.scopes.join(" "));
        }
    }
}

/// Records the `network.*` attributes of the request in `ctx`.
fn network_attributes(span: &tracing::Span, ctx: &Context) {
    for (attribute, value) in super::network_attributes(ctx) {
        span.record(attribute, value);
    }
}

/// The `network.protocol.version` of a request `ctx` received over HTTP.
#[cfg(feature = "http-server")]
pub(super) fn http_version(ctx: &Context) -> Option<&'static str> {
    ctx.http_version().map(protocol_version)
}

#[cfg(not(feature = "http-server"))]
pub(super) fn http_version(_: &Context) -> Option<&'static str> {
    None
}

/// `version` as OpenTelemetry's `network.protocol.version` writes it.
#[cfg(feature = "http-server")]
pub(super) fn protocol_version(version: http::Version) -> &'static str {
    match version {
        http::Version::HTTP_09 => "0.9",
        http::Version::HTTP_10 => "1.0",
        http::Version::HTTP_2 => "2",
        http::Version::HTTP_3 => "3",
        _ => "1.1",
    }
}

/// What a route reaches: the attributes Python `FastMCP`'s `server_span`
/// gives a component request, before and after the component resolves.
struct Target {
    method: String,
    name: String,
    component_type: &'static str,
    key: String,
}

impl Target {
    /// The target of `request`, or `None` for a method that names no
    /// component and lists none, which keeps the span its request opened.
    fn of(request: &Incoming<'_>) -> Option<Self> {
        let (method, component) = (&*request.method, request.component);
        let (component_type, named) = match method {
            "tools/list" => ("tool", false),
            // A read keeps the method as its name, as Python's does.
            "resources/list" | "resources/read" => ("resource", false),
            "resources/templates/list" => ("resource_template", false),
            "prompts/list" => ("prompt", false),
            "tools/call" => ("tool", true),
            "prompts/get" => ("prompt", true),
            _ => return None,
        };
        let name = if named {
            format!("{method} {component}")
        } else {
            method.to_owned()
        };
        Some(Self {
            method: method.to_owned(),
            name,
            component_type,
            key: component.to_owned(),
        })
    }

    /// Records the target's attributes on `span`, and those of the
    /// component in `server` that serves it, when there is one.  It looks
    /// the component up only for a span a subscriber records, so a server
    /// with no telemetry pays for no lookup.
    fn record(&self, span: &tracing::Span, server: &ServerHandle) {
        if span.is_disabled() {
            return;
        }
        let key = self.key.as_str();
        span.record("fastmcp.component.type", self.component_type);
        span.record("fastmcp.component.key", key);
        match self.method.as_str() {
            "tools/call" => {
                span.record("gen_ai.tool.name", key);
                span.record("gen_ai.operation.name", "execute_tool");
            }
            "prompts/get" => {
                span.record("gen_ai.prompt.name", key);
            }
            "resources/read" => {
                span.record("mcp.resource.uri", key);
            }
            _ => {}
        }
        if let Some((component_type, key)) = resolve(server, &self.method, key) {
            span.record("fastmcp.component.type", component_type);
            span.record("fastmcp.component.key", key);
            span.record("fastmcp.provider.type", "LocalProvider");
        }
    }
}

/// The type and key of the component in `server` that a request with
/// `method` for `target` reaches, in Python `FastMCP`'s form, such as
/// `tool:greet@`; `None` for a list, or for a component the server does
/// not have.
fn resolve(server: &ServerHandle, method: &str, target: &str) -> Option<(&'static str, String)> {
    let components = server.read();
    let component_type = match method {
        "tools/call" => components.tools.get(target).map(|_| "tool"),
        "prompts/get" => components.prompts.get(target).map(|_| "prompt"),
        "resources/read" => {
            return match components.resources.serving(target)? {
                (true, uri_template) => {
                    Some(("resource_template", format!("template:{uri_template}@")))
                }
                (false, uri) => Some(("resource", format!("resource:{uri}@"))),
            };
        }
        _ => None,
    }?;
    Some((component_type, format!("{component_type}:{target}@")))
}

/// How a route records its request.
enum Routed {
    /// The request's own span, renamed after the component; the request
    /// records how it ends.  Dropping the claim, with the route, releases
    /// the span for the next route of the request.
    Claimed(Claim),
    /// A span of the route's own, on which the route records how it ends,
    /// with the name of the component the request asked for, which a
    /// masked error names.
    Own(tracing::Span, Hooks, String),
    /// No span: the request names no component.
    Untraced,
}

impl Routed {
    /// Opens the route of `ctx`'s request in `server`, as Python
    /// `FastMCP`'s `server_span` does: the route claims the span of the
    /// request `ctx` serves when no other route holds it, and a request
    /// inside a route that holds it gets a span of kind `internal`.  The
    /// request's span is found in `ctx`, not as the current span, so a span
    /// a middleware opens around the rest of the chain does not split the
    /// request.  A route with no request span, such as one run with a
    /// detached context, gets a span of kind `server`.
    fn enter(server: &ServerHandle, ctx: &Context, request: &Incoming<'_>) -> Self {
        let Some(target) = Target::of(request) else {
            return Self::Untraced;
        };
        let trace = ctx.get::<RequestTrace>();
        if let Some(claim) = trace.as_ref().and_then(Claim::take) {
            let (span, hooks) = (&claim.0.0.span, &claim.0.0.hooks);
            span.record("otel.name", target.name.as_str());
            target.record(span, server);
            for hook in hooks.iter() {
                hook.renamed(span, &target.name);
            }
            return Self::Claimed(claim);
        }
        let kind = if trace.is_some() {
            "internal"
        } else {
            "server"
        };
        let span = route_span(kind, &target.name, &target.method, &server.name());
        request_attributes(&span, ctx);
        target.record(&span, server);
        // The hooks of the request's server, which a mounted or called
        // server may not register, export the spans inside it too.
        let hooks = trace.map_or_else(|| server.read().telemetry.clone(), |t| t.0.hooks.clone());
        Self::Own(span, hooks, target.key)
    }

    /// The route's span and the name or URI its request asked for, which a
    /// mount's delegation records the component it reached on.
    fn route(&self, request: &Incoming<'_>) -> Option<Route> {
        let span = match self {
            Self::Claimed(claim) => claim.0.0.span.clone(),
            Self::Own(span, ..) => span.clone(),
            Self::Untraced => return None,
        };
        let key = request.component.to_owned();
        Some(Route { span, key })
    }

    /// The span the route's answer runs in.  A claimed route leaves the
    /// current span current, as Python's leaves a middleware's span
    /// active: `Span::none()` enters nothing.
    fn span(&self) -> tracing::Span {
        match self {
            Self::Own(span, ..) => span.clone(),
            Self::Claimed(_) | Self::Untraced => tracing::Span::none(),
        }
    }

    /// Records how a route with a span of its own ended: as `server` shows
    /// `error` to whoever sent the request, or as the internal error a
    /// panic becomes.  The request records how a claimed route ended.
    fn finish(&self, outcome: Outcome<'_>, subject: Subject, server: &ServerHandle) {
        let Self::Own(span, hooks, name) = self else {
            return;
        };
        let mask = server.read().options.mask_error_details;
        let failure = match outcome {
            Outcome::Panicked => Some(Failure::protocol(&panicked())),
            Outcome::Failed(error) => Some(shown_failure(error, subject, mask, name)),
            Outcome::Answered => None,
        };
        if let Some(failure) = failure {
            failure.record(span, hooks);
        }
    }
}

/// How a route's answer ended.
#[derive(Clone, Copy)]
enum Outcome<'a> {
    Answered,
    Failed(&'a RequestError),
    Panicked,
}

impl<'a> Outcome<'a> {
    fn of(error: Option<&'a RequestError>) -> Self {
        error.map_or(Self::Answered, Self::Failed)
    }
}

/// The failure `error` shows the client of a request about `subject`, from
/// a server whose masking setting is `mask`, for the component `name`.
fn shown_failure(error: &RequestError, subject: Subject, mask: bool, name: &str) -> Failure {
    match error.shown(subject, mask, name) {
        Ok(text) => Failure::new(TOOL_ERROR, text),
        Err(error) => Failure::protocol(&error),
    }
}

/// The last step of `server`'s middleware chain: answers `operation` in
/// the span its route records, as Python `FastMCP`'s `server_span` does
/// around the code that finds and runs a component.
pub(crate) async fn route<O: Hooked>(
    server: ServerHandle,
    operation: O,
    ctx: Context,
) -> Result<O::Output, RequestError> {
    let request = operation.incoming();
    let routed = Routed::enter(&server, &ctx, &request);
    let route = routed.route(&request);
    drop(request);
    let answer = operation.answer(ctx).instrument(routed.span());
    let answer = ROUTE.scope(route, answer);
    let outcome = match AssertUnwindSafe(answer).catch_unwind().await {
        Ok(outcome) => outcome,
        Err(payload) => {
            routed.finish(Outcome::Panicked, O::SUBJECT, &server);
            std::panic::resume_unwind(payload)
        }
    };
    routed.finish(Outcome::of(outcome.as_ref().err()), O::SUBJECT, &server);
    outcome
}

tokio::task_local! {
    /// The route whose answer runs on this task, if it records a span.
    static ROUTE: Option<Route>;
}

/// A route that records a span, as a mount's delegation inside it sees it.
#[derive(Clone)]
struct Route {
    span: tracing::Span,
    /// The name or URI the route's request asked for.
    key: String,
}

impl Route {
    /// The route that runs on this task, when its span is recorded.
    fn current() -> Option<Self> {
        let route = ROUTE.try_with(Option::clone).ok().flatten();
        route.filter(|route| !route.span.is_disabled())
    }

    /// Records on the route's span the mounted component that `delegation`
    /// reached, as Python's root span has a mounted component's attributes:
    /// its key as the mounting server names it, the provider
    /// `FastMCPProvider`, and its name, URI, or URI template in the mounted
    /// server.  A template's key in the mounting server is the template the
    /// mounting server lists, which a lookup finds.
    async fn delegated(&self, delegation: &Delegation<'_>, template: Option<&str>, ctx: &Context) {
        let span = &self.span;
        span.record("fastmcp.provider.type", "FastMCPProvider");
        let original = delegation.component;
        match (delegation.method, template) {
            ("tools/call", _) => {
                span.record("fastmcp.component.key", format!("tool:{}@", self.key));
                span.record("fastmcp.delegate.original_name", original);
            }
            ("prompts/get", _) => {
                span.record("fastmcp.component.key", format!("prompt:{}@", self.key));
                span.record("fastmcp.delegate.original_name", original);
            }
            (_, Some(template)) => {
                let found = crate::providers::found_resource(ctx.server(), &self.key, ctx).await;
                let listed = found.and_then(crate::resources::serve::Listed::template);
                span.record("fastmcp.component.type", "resource_template");
                let keys = listed
                    .into_iter()
                    .map(|t| format!("template:{}@", t.uri_template));
                keys.for_each(|key| {
                    span.record("fastmcp.component.key", key);
                });
                span.record("fastmcp.delegate.original_uri_template", template);
            }
            (_, None) => {
                span.record("fastmcp.component.key", format!("resource:{}@", self.key));
                span.record("fastmcp.delegate.original_uri", original);
            }
        }
    }
}

/// A mount's request into the server it mounts: its method, the
/// component it names as that server knows it, and what it is about.
pub(crate) struct Delegation<'a> {
    method: &'a str,
    component: &'a str,
    subject: Subject,
}

impl<'a> Delegation<'a> {
    pub(crate) fn new(method: &'a str, component: &'a str, subject: Subject) -> Self {
        Self {
            method,
            component,
            subject,
        }
    }

    /// Runs `delegation`, the request into the server `child`, in a span of
    /// kind `internal` named `delegate {component}`, as Python `FastMCP`'s
    /// `delegate_span` does, and turns its error into the one the mounting
    /// server sees with `masked` outside that span, so the span gets no
    /// event `masked` logs.  A failure records what the mounting server,
    /// whose context `ctx` is, shows its client: its masking setting
    /// decides, so the span holds no text that either server hides.  A
    /// template's read has the template as its key, as Python's does.
    pub(crate) async fn run<T>(
        self,
        ctx: &Context,
        child: &ServerHandle,
        delegation: impl Future<Output = Result<T, RequestError>>,
        masked: impl FnOnce(RequestError) -> RequestError,
    ) -> Result<T, RequestError> {
        let span = self.open(ctx, child).await;
        let delegation = AssertUnwindSafe(delegation.instrument(span.clone()));
        let outcome = delegation.catch_unwind().await.map(|o| o.map_err(masked));
        let ended = match &outcome {
            Ok(answer) => Outcome::of(answer.as_ref().err()),
            Err(_) => Outcome::Panicked,
        };
        self.finish(&span, ended, ctx);
        outcome.unwrap_or_else(|payload| std::panic::resume_unwind(payload))
    }

    /// Opens the delegation's span, and records on the span of the route
    /// it runs in the mounted component it reaches.  It is apart from
    /// [`run`](Self::run), which is generic, so that one build of it runs
    /// every line.
    async fn open(&self, ctx: &Context, child: &ServerHandle) -> tracing::Span {
        let span = delegate_span(self.component, self.method);
        let read = !span.is_disabled() && self.method == "resources/read";
        let template = read
            .then(|| child_template(child, self.component))
            .flatten();
        if let Some(template) = &template {
            span.record("fastmcp.component.key", template.as_str());
        }
        if let Some(route) = Route::current() {
            route.delegated(self, template.as_deref(), ctx).await;
        }
        span
    }

    /// Records how the delegation ended on its span, as the mounting
    /// server, whose context `ctx` is, shows it.
    fn finish(&self, span: &tracing::Span, ended: Outcome<'_>, ctx: &Context) {
        let mask = ctx.mask_error_details();
        let failure = match ended {
            Outcome::Answered => return,
            Outcome::Failed(error) => shown_failure(error, self.subject, mask, self.component),
            Outcome::Panicked => Failure::protocol(&panicked()),
        };
        failure.record(span, &ctx.server().read().telemetry);
    }
}

/// The URI template of `child`'s own template that serves `uri`, if one
/// does.
fn child_template(child: &ServerHandle, uri: &str) -> Option<String> {
    match child.read().resources.serving(uri)? {
        (true, uri_template) => Some(uri_template.to_owned()),
        (false, _) => None,
    }
}

/// The span of a mount's request into the server it mounts.
fn delegate_span(component: &str, method: &str) -> tracing::Span {
    tracing::info_span!(target: super::TARGET, "delegate", otel.name = format!("delegate {component}"), otel.kind = "internal", otel.status_code = Empty, otel.status_description = Empty, fastmcp.provider.type = "FastMCPProvider", fastmcp.component.key = component, mcp.method.name = method, error.type = Empty, rpc.response.status_code = Empty)
}
