//! `tasks/get` and `tasks/cancel`: a task's state while it runs and after,
//! and the errors for a task the caller cannot reach.

#![expect(
    clippy::unwrap_used,
    reason = "test helpers fail the test the same way the tests do"
)]

mod harness;

use std::sync::Arc;

use fastmcp::{
    Context, FastMCP,
    client::Client,
    protocol::{GetTaskParams, TASKS_EXTENSION_ID},
    tools::Tool,
};
use fastmcp_tasks::TasksExtension;
use harness::{Served, cancel, connect, get, settle, start};
use rstest::rstest;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Notify;

#[derive(Deserialize, JsonSchema)]
struct Empty {}

/// A task tool that reports progress with message `stage`, then waits for
/// `go` before it returns `done`.
fn staged(go: Arc<Notify>) -> Tool {
    Tool::new("staged", move |ctx: Context, _: Empty| {
        let go = Arc::clone(&go);
        async move {
            ctx.report_progress(1.0, Some(2.0), Some("stage one")).await;
            go.notified().await;
            "done"
        }
    })
    .task(true)
}

fn server(tool: Tool) -> FastMCP {
    FastMCP::new("s")
        .tool(tool)
        .extension(TasksExtension::new().name(harness::docket_name()))
}

/// Polls task `id` until `seen` holds for it.
async fn wait_for(client: &Client, id: &str, seen: impl Fn(&Value) -> bool) -> Value {
    let polled = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let task = get(client, id).await.unwrap();
            if seen(&task) {
                return task;
            }
            tokio::task::yield_now().await;
        }
    });
    polled
        .await
        .expect("the task did not reach the state in 10 seconds")
}

#[tokio::test]
async fn a_running_task_reports_its_progress_message() {
    let go = Arc::new(Notify::new());
    let client = connect(&server(staged(Arc::clone(&go)))).await;
    let id = start(&client, "staged", json!({})).await;

    let running = wait_for(&client, &id, |task| task["statusMessage"] == "stage one").await;
    go.notify_one();
    let done = settle(&client, &id).await;

    assert_eq!(
        (
            &running["status"],
            &done["status"],
            &done["result"]["content"][0]["text"]
        ),
        (&json!("working"), &json!("completed"), &json!("done"))
    );
}

#[tokio::test]
async fn a_cancelled_task_stays_cancelled() {
    let go = Arc::new(Notify::new());
    let client = connect(&server(staged(Arc::clone(&go)))).await;
    let id = start(&client, "staged", json!({})).await;
    wait_for(&client, &id, |task| task["statusMessage"] == "stage one").await;

    cancel(&client, &id).await.unwrap();
    go.notify_one();
    let after = get(&client, &id).await.unwrap();

    assert_eq!(after["status"], "cancelled");
}

#[tokio::test]
async fn cancelling_an_ended_task_leaves_it_as_it_ended() {
    let tool = Tool::new("quick", |_: Context, _: Empty| async { "quick" }).task(true);
    let client = connect(&server(tool)).await;
    let id = start(&client, "quick", json!({})).await;
    settle(&client, &id).await;

    cancel(&client, &id).await.unwrap();
    let after = get(&client, &id).await.unwrap();

    assert_eq!(after["status"], "completed");
}

#[rstest]
#[case::get("get")]
#[case::cancel("cancel")]
#[tokio::test]
async fn an_unknown_task_is_not_found(#[case] method: &str) {
    let client = connect(&server(staged(Arc::default()))).await;

    let refused = match method {
        "get" => get(&client, "nope").await.map(|_| ()),
        _ => cancel(&client, "nope").await,
    };

    assert_eq!(
        refused.unwrap_err(),
        (-32602, "Task nope not found".to_owned())
    );
}

#[tokio::test]
async fn rmcp_refuses_a_client_without_the_extension() {
    let mcp = server(staged(Arc::default()));
    let tasks = connect(&mcp).await;
    let id = start(&tasks, "staged", json!({})).await;
    let plain = Client::connect(&mcp).await.unwrap();

    let refused = plain.peer().get_task(GetTaskParams::new(id)).await;

    let rmcp::ServiceError::McpError(error) = refused.unwrap_err() else {
        panic!("not a JSON-RPC error");
    };
    assert_eq!(
        (error.code.0, error.message.as_ref(), error.data),
        (
            -32021,
            "Missing required client capability",
            Some(json!({ "requiredCapabilities": { "extensions": { TASKS_EXTENSION_ID: {} } } }))
        )
    );
}

#[tokio::test]
async fn a_completed_task_whose_tool_was_removed_is_refused() {
    let tool = Tool::new("quick", |_: Context, _: Empty| async { "quick" }).task(true);
    let mcp = server(tool);
    let client = connect(&mcp).await;
    let id = start(&client, "quick", json!({})).await;
    settle(&client, &id).await;

    mcp.handle().remove_tool("quick");
    let refused = get(&client, &id).await;

    assert_eq!(
        refused.unwrap_err(),
        (
            -32603,
            "Component not found for task: tool:quick".to_owned()
        )
    );
}

#[tokio::test]
async fn another_caller_s_task_is_not_found() {
    let tool = Tool::new("quick", |_: Context, _: Empty| async { "quick" }).task(true);
    let served = Served::start(server(tool)).await;
    let (alice, bob) = (served.client("alice").await, served.client("bob").await);
    let id = start(&alice, "quick", json!({})).await;

    let (own, other) = (settle(&alice, &id).await, get(&bob, &id).await);

    assert_eq!(
        (&own["status"], other.unwrap_err()),
        (
            &json!("completed"),
            (-32602, format!("Task {id} not found"))
        )
    );
}
