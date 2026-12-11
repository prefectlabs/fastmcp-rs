//! The spans of a request a mounted server answers, and the `network.*`
//! attributes of each transport.

use rstest::rstest;
use serde_json::json;

use super::{Calls, Spans, server};
use crate::{
    Context, FastMCP, TransportKind,
    client::{Client, ConnectOptions, ConnectTarget, Connection},
    middleware::{Middleware, Next, RequestError},
    protocol::{CallToolRequestParams, CallToolResponse},
};

/// `server()` mounted on a server named `parent` under the namespace
/// `child`.
fn parent_of(child: &FastMCP) -> FastMCP {
    FastMCP::new("parent").mount(child, Some("child"))
}

#[tokio::test]
async fn a_mounted_call_records_a_delegate_span_between_the_two_servers_spans() {
    let (spans, _guard) = Spans::capture();
    let client = Client::connect(&parent_of(&server())).await.unwrap();

    client.call_tool("child_greet", json!({})).await.unwrap();
    client.close().await.unwrap();

    let delegate = spans.named("delegate greet");
    let fields = [
        "otel.kind",
        "fastmcp.provider.type",
        "fastmcp.component.key",
        "mcp.method.name",
        "otel.status_code",
    ];
    let inner = spans.named("tools/call greet");
    let root = spans.named("tools/call child_greet");
    let mounted = [
        "fastmcp.component.key",
        "fastmcp.provider.type",
        "fastmcp.delegate.original_name",
    ];
    assert_eq!(
        (
            mounted.map(|field| root.get(field)),
            fields.map(|field| delegate.get(field)),
            delegate.parent.as_deref(),
            inner.parent.as_deref(),
            inner.get("otel.kind"),
        ),
        (
            ["tool:child_greet@", "FastMCPProvider", "greet"],
            ["internal", "FastMCPProvider", "greet", "tools/call", ""],
            Some("tools/call child_greet"),
            Some("delegate greet"),
            "internal",
        )
    );
}

#[rstest]
#[case::fixed("config://child/app", "config://app", ["resource", "resource:config://child/app@", "config://app", ""])]
#[case::template("users://child/7/profile", "users://{id}/profile", ["resource_template", "template:users://child/{id}/profile@", "", "users://{id}/profile"])]
#[tokio::test]
async fn a_mounted_read_records_the_resource_or_template_it_reaches(
    #[case] uri: &str,
    #[case] key: &str,
    #[case] root_fields: [&str; 4],
) {
    let (spans, _guard) = Spans::capture();
    let client = Client::connect(&parent_of(&server())).await.unwrap();

    client.read_resource(uri).await.unwrap();
    client.close().await.unwrap();

    let original = uri.replace("child/", "");
    let delegate = spans.named(&format!("delegate {original}"));
    let root = spans
        .closed()
        .into_iter()
        .find(|s| s.get("mcp.resource.uri") == uri);
    let root = root.unwrap();
    let fields = [
        "fastmcp.component.type",
        "fastmcp.component.key",
        "fastmcp.delegate.original_uri",
        "fastmcp.delegate.original_uri_template",
    ];
    assert_eq!(
        (
            delegate.get("fastmcp.component.key"),
            fields.map(|field| root.get(field))
        ),
        (key, root_fields)
    );
}

#[tokio::test]
async fn a_mounted_prompt_records_its_name_in_the_mounted_server() {
    let (spans, _guard) = Spans::capture();
    let client = Client::connect(&parent_of(&server())).await.unwrap();

    client
        .get_prompt("child_greeting", json!({}))
        .await
        .unwrap();
    client.close().await.unwrap();

    let root = spans.named("prompts/get child_greeting");
    let fields = ["fastmcp.component.key", "fastmcp.delegate.original_name"];
    assert_eq!(
        fields.map(|field| root.get(field)),
        ["prompt:child_greeting@", "greeting"]
    );
}

#[rstest]
#[case::nobody_masks(false, false, "password=hunter2")]
#[case::the_child_masks(true, false, "Error calling tool 'failing_tool'")]
#[case::the_parent_masks(false, true, "Error calling tool 'failing_tool'")]
#[tokio::test]
async fn a_failed_delegation_records_what_the_mounting_server_shows(
    #[case] child_masks: bool,
    #[case] parent_masks: bool,
    #[case] want: &str,
) {
    let (spans, _guard) = Spans::capture();
    let calls = Calls::default();
    let child = server().mask_error_details(child_masks);
    let parent = parent_of(&child)
        .mask_error_details(parent_masks)
        .telemetry(calls.clone());
    let client = Client::connect(&parent).await.unwrap();

    let _ = client.call_tool("child_failing_tool", json!({})).await;
    client.close().await.unwrap();

    let delegate = spans.named("delegate failing_tool");
    let fields = ["otel.status_code", "error.type", "otel.status_description"];
    let failed = format!("failed tool_error {want}");
    assert_eq!(
        (
            fields.map(|field| delegate.get(field)),
            calls.seen().contains(&failed)
        ),
        (["error", "tool_error", want], true)
    );
}

/// Panics on a call to the tool `greet`.
struct Panics;

impl Middleware for Panics {
    async fn on_call_tool(
        &self,
        params: CallToolRequestParams,
        ctx: Context,
        next: Next<CallToolRequestParams, CallToolResponse>,
    ) -> Result<CallToolResponse, RequestError> {
        assert!(params.name != "greet", "the middleware panicked");
        next.run(params, ctx).await
    }
}

#[tokio::test]
async fn a_delegation_that_panics_ends_its_span_as_an_internal_error() {
    let (spans, _guard) = Spans::capture();
    let child = server().middleware(Panics);
    let client = Client::connect(&parent_of(&child)).await.unwrap();

    let _ = client
        .call_tool("child_greet", json!({}))
        .await
        .unwrap_err();
    client.close().await.unwrap();

    let delegate = spans.named("delegate greet");
    let fields = ["otel.status_code", "error.type", "rpc.response.status_code"];
    assert_eq!(
        fields.map(|field| delegate.get(field)),
        ["error", "-32603", "-32603"]
    );
}

/// Connects to `server()` over an in-process byte stream, as it serves a
/// client that connected over `transport`.
struct Over(Option<TransportKind>);

impl ConnectTarget for Over {
    async fn connect(
        self,
        options: ConnectOptions,
    ) -> Result<Connection, crate::client::ClientError> {
        let (server_io, client_io) = tokio::io::duplex(64 * 1024);
        let (read, write) = tokio::io::split(server_io);
        tokio::spawn(async move { server().serve_as(self.0, read, write).await });
        Connection::over(client_io, options).await
    }
}

#[rstest]
#[case::stdio(Some(TransportKind::Stdio), "pipe")]
#[case::a_stream_the_program_serves(None, "")]
#[case::memory(Some(TransportKind::Memory), "")]
#[tokio::test]
async fn a_request_records_its_transport_as_python_names_it(
    #[case] transport: Option<TransportKind>,
    #[case] want: &str,
) {
    let (spans, _guard) = Spans::capture();
    let client = Client::connect(Over(transport)).await.unwrap();

    client.list_tools().await.unwrap();
    client.close().await.unwrap();

    let span = spans.named("tools/list");
    let protocol = ["network.protocol.name", "network.protocol.version"];
    assert_eq!(
        (
            span.get("network.transport"),
            protocol.map(|field| span.get(field))
        ),
        (want, ["", ""])
    );
}
