use fastmcp::{
    Context, FastMCP,
    client::Client,
    protocol::{CallToolRequestParams, JsonObject},
    providers::Provider,
    proxy::ProxyProvider,
    tools::Tool,
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{
        Barrier, Notify,
        mpsc::{UnboundedReceiver, unbounded_channel},
    },
    time::timeout,
};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn overlapping_requests_keep_progress_separate_and_drop_ambiguous_logs() {
    let barrier = Arc::new(Barrier::new(2));
    let backend = FastMCP::new("work").tool(Tool::new(
        "work",
        move |ctx: Context, params: JsonObject| {
            let barrier = barrier.clone();
            async move {
                barrier.wait().await;
                ctx.info("private").await;
                ctx.report_progress(1., None, params["name"].as_str()).await;
                barrier.wait().await;
                "done"
            }
        },
    ));
    let gateway = fastmcp::create_proxy(super::connect(&backend).await);
    let (a, mut alice) = unbounded_channel();
    let (b, mut bob) = unbounded_channel();
    let (logs, mut messages) = unbounded_channel();
    let another = logs.clone();
    let first = Client::builder()
        .on_log(move |_| logs.send(()).unwrap())
        .on_progress(move |p| a.send(p.message.unwrap()).unwrap())
        .connect(&gateway)
        .await
        .unwrap();
    let second = Client::builder()
        .on_log(move |_| another.send(()).unwrap())
        .on_progress(move |p| b.send(p.message.unwrap()).unwrap())
        .connect(&gateway)
        .await
        .unwrap();
    timeout(Duration::from_secs(2), async {
        tokio::try_join!(
            first.call_tool("work", json!({"name":"Alice"})),
            second.call_tool("work", json!({"name":"Bob"}))
        )
        .unwrap();
        assert_eq!(alice.recv().await.as_deref(), Some("Alice"));
        assert_eq!(bob.recv().await.as_deref(), Some("Bob"));
    })
    .await
    .unwrap();
    assert!(alice.try_recv().is_err());
    assert!(bob.try_recv().is_err());
    assert!(messages.try_recv().is_err());
    first.close().await.unwrap();
    second.close().await.unwrap();
}

#[tokio::test]
async fn cancellation_interrupts_an_outstanding_backend_request() {
    let started = Arc::new(Notify::new());
    let waiting = started.clone();
    let backend =
        FastMCP::new("work").tool(Tool::new("wait", move |ctx: Context, _: JsonObject| {
            waiting.notify_one();
            async move {
                ctx.cancelled().await;
                "done"
            }
        }));
    let proxy = ProxyProvider::new(super::connect(&backend).await);
    let snapshot = super::catalogs::context("tools/call", "one").snapshot();
    let token = CancellationToken::new();
    let ctx =
        Context::detached(&FastMCP::new("front").handle(), snapshot, (), token.clone()).unwrap();
    let call = proxy.call_tool(CallToolRequestParams::new("wait"), ctx);
    let cancel = async {
        started.notified().await;
        token.cancel();
    };
    let (result, ()) = timeout(Duration::from_secs(2), async { tokio::join!(call, cancel) })
        .await
        .unwrap();
    assert!(result.is_err());
}

/// A client whose log messages arrive on the receiver.
#[expect(deprecated, reason = "logging remains supported for 2026-07-28")]
async fn listening(gateway: &FastMCP) -> (Client, UnboundedReceiver<Value>) {
    let (sender, logs) = unbounded_channel();
    let client = Client::builder()
        .on_log(move |message| sender.send(message.data["msg"].clone()).unwrap())
        .connect(gateway)
        .await
        .unwrap();
    (client, logs)
}

/// Everything `client` logged in 300 calls that name it `name`.
async fn logged(client: Client, mut logs: UnboundedReceiver<Value>, name: &str) -> Vec<Value> {
    for _ in 0..300 {
        let arguments = json!({ "name": name });
        client.call_tool("work", arguments).await.unwrap();
    }
    client.close().await.unwrap();
    std::iter::from_fn(|| logs.try_recv().ok()).collect()
}

// Each call logs just before it answers, so its message and the end of its
// request reach the proxy together while the other caller begins one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_logged_just_before_an_answer_never_reaches_another_caller() {
    let work = |ctx: Context, params: JsonObject| async move {
        ctx.info(params["name"].as_str().unwrap()).await;
        "done"
    };
    let backend = FastMCP::new("work").tool(Tool::new("work", work));
    let gateway = fastmcp::create_proxy(super::connect(&backend).await);
    let (alice, for_alice) = listening(&gateway).await;
    let (bob, for_bob) = listening(&gateway).await;

    let (alice, bob) = tokio::join!(
        tokio::spawn(logged(alice, for_alice, "Alice")),
        tokio::spawn(logged(bob, for_bob, "Bob")),
    );

    assert!(!alice.unwrap().contains(&json!("Bob")));
    assert!(!bob.unwrap().contains(&json!("Alice")));
}
