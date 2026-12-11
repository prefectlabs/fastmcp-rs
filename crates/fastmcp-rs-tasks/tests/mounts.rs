//! Task tools that a mounted server serves: the parent's extension runs
//! them, the child's does not run them again, and a parent without the
//! extension does not serve them.

#![expect(
    clippy::unwrap_used,
    reason = "test helpers fail the test the same way the tests do"
)]

mod harness;

use fastmcp::{
    Context, FastMCP,
    auth::require_scopes,
    client::Client,
    protocol::CallToolResponse,
    tools::{TaskConfig, Tool},
};
use fastmcp_tasks::TasksExtension;
use harness::{call, connect, result_text, settle, start};
use rstest::rstest;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;

#[derive(Deserialize, JsonSchema)]
struct Empty {}

fn report(task: impl Into<TaskConfig>) -> Tool {
    Tool::new("report", |_: Context, _: Empty| async { "the report" }).task(task)
}

fn tasks() -> TasksExtension {
    TasksExtension::new().name(harness::docket_name())
}

/// A parent with the tasks extension that mounts `child` under `ns`.
fn parent(child: &FastMCP) -> FastMCP {
    FastMCP::new("parent")
        .extension(tasks())
        .mount(child, Some("ns"))
}

#[rstest]
#[case::child_without_the_extension(FastMCP::new("child").tool(report(true)))]
#[case::child_with_its_own(FastMCP::new("child").tool(report(true)).extension(tasks()))]
#[tokio::test]
async fn the_parent_runs_a_child_s_task_tool_once(#[case] child: FastMCP) {
    let client = connect(&parent(&child)).await;

    let id = start(&client, "ns_report", json!({})).await;
    let task = settle(&client, &id).await;

    assert_eq!(
        (&task["status"], result_text(&task)),
        (&json!("completed"), "the report")
    );
}

#[rstest]
#[case::renamed(FastMCP::new("parent").extension(tasks()).mount_with_tool_names(
    &FastMCP::new("child").tool(report(true)), None, [("report", "summary")]
), "summary")]
#[case::nested(FastMCP::new("parent").extension(tasks()).mount(
    &FastMCP::new("middle").mount(&FastMCP::new("child").tool(report(true)), Some("in")), Some("out")
), "out_in_report")]
#[tokio::test]
async fn a_renamed_or_nested_tool_keeps_its_mode(#[case] mcp: FastMCP, #[case] name: &str) {
    let client = connect(&mcp).await;

    let id = start(&client, name, json!({})).await;

    assert_eq!(result_text(&settle(&client, &id).await), "the report");
}

#[tokio::test]
async fn a_child_s_forbidden_tool_runs_at_once() {
    let client = connect(&parent(&FastMCP::new("child").tool(report(false)))).await;

    let response = call(&client, "ns_report", json!({})).await.unwrap();

    assert!(matches!(response, CallToolResponse::Complete(_)));
}

#[tokio::test]
async fn a_child_s_hidden_task_tool_answers_as_an_unknown_tool_does() {
    let hidden = report(TaskConfig::required()).auth(require_scopes(["admin"]));
    let client = connect(&parent(&FastMCP::new("child").tool(hidden))).await;

    let (hidden, unknown) = (
        call(&client, "ns_report", json!({})).await.unwrap_err(),
        call(&client, "ns_nothing", json!({})).await.unwrap_err(),
    );

    assert_eq!(
        (hidden.0, hidden.1.replace("ns_report", "X")),
        (unknown.0, unknown.1.replace("ns_nothing", "X"))
    );
}

#[tokio::test]
async fn a_parent_without_the_extension_does_not_serve_a_child_s_task_tool() {
    let child = FastMCP::new("child").tool(report(true)).extension(tasks());
    let mcp = FastMCP::new("parent").mount(&child, Some("ns"));

    let refused = Client::connect(&mcp).await;

    assert!(
        refused
            .unwrap_err()
            .to_string()
            .contains("the server has none")
    );
}
