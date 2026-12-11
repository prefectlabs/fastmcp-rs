//! The extension's worker: its settings, what its stop does to running
//! tasks, and servers that share one docket.

#![expect(
    clippy::unwrap_used,
    reason = "test helpers fail the test the same way the tests do"
)]

mod harness;

use std::sync::Arc;

use fastmcp::{Context, FastMCP, tools::Tool};
use fastmcp_tasks::TasksExtension;
use harness::{connect, get, settle, start};
use rstest::rstest;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Notify;

#[derive(Deserialize, JsonSchema)]
struct Empty {}

/// A task tool that tells `started` when it runs, then runs until it is
/// cancelled.
fn forever(started: Arc<Notify>) -> Tool {
    Tool::new("forever", move |_: Context, _: Empty| {
        let started = Arc::clone(&started);
        async move {
            started.notify_one();
            std::future::pending::<String>().await
        }
    })
    .task(true)
}

fn quick() -> Tool {
    Tool::new("quick", |_: Context, _: Empty| async { "quick" }).task(true)
}

#[tokio::test]
async fn a_stop_fails_the_running_tasks_and_another_server_reports_them() {
    let (name, started) = (harness::docket_name(), Arc::new(Notify::new()));
    let first = FastMCP::new("s")
        .tool(forever(Arc::clone(&started)))
        .extension(
            TasksExtension::new()
                .name(name.clone())
                .worker_name("first"),
        );
    let running = first.start().await.unwrap();
    let client = connect(&first).await;
    let id = start(&client, "forever", json!({})).await;
    started.notified().await;
    client.close().await.unwrap();

    running.stop().await;
    let second = FastMCP::new("s")
        .tool(forever(Arc::default()))
        .extension(TasksExtension::new().name(name));
    let task = settle(&connect(&second).await, &id).await;

    assert_eq!(
        (
            &task["status"],
            &task["statusMessage"],
            &task["error"]["code"]
        ),
        (
            &json!("failed"),
            &json!("The task stopped before it finished."),
            &json!(-32603)
        )
    );
}

#[rstest]
#[case::concurrency(TasksExtension::new().concurrency(0), "concurrency, max_tasks, and max_tasks_per_caller must each be at least 1")]
#[case::max_tasks(TasksExtension::new().max_tasks(0), "concurrency, max_tasks, and max_tasks_per_caller must each be at least 1")]
#[case::per_caller(TasksExtension::new().max_tasks_per_caller(0), "concurrency, max_tasks, and max_tasks_per_caller must each be at least 1")]
#[case::ttl(TasksExtension::new().execution_ttl(std::time::Duration::ZERO), "the execution TTL must be positive")]
#[case::url(TasksExtension::new().url("nonsense://"), "")]
#[tokio::test]
async fn bad_settings_keep_the_server_from_starting(
    #[case] extension: TasksExtension,
    #[case] reason: &str,
) {
    let mcp = FastMCP::new("s").tool(quick()).extension(extension);

    let refused = mcp.start().await.unwrap_err();

    assert!(refused.to_string().contains(reason), "{refused}");
}

#[tokio::test]
async fn a_task_s_ttl_is_the_execution_ttl() {
    let extension = TasksExtension::default()
        .name(harness::docket_name())
        .url("memory://")
        .concurrency(1)
        .execution_ttl(std::time::Duration::from_secs(60));
    let client = connect(&FastMCP::new("s").tool(quick()).extension(extension)).await;

    let id = start(&client, "quick", json!({})).await;
    let task: Value = get(&client, &id).await.unwrap();

    assert_eq!(task["ttlMs"], 60_000);
}
