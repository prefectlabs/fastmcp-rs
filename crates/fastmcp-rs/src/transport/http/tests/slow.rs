//! Clients that send a request slowly or never finish it, and servers that
//! take their time to answer.

use std::{net::SocketAddr, time::Duration};

use axum::{Router, body::Bytes, routing::post};
use rstest::rstest;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    sync::oneshot,
};

use super::{Numbers, listener, meta, server};
use crate::{
    Context, FastMCP,
    auth::tests::TableProvider,
    tools::Tool,
    transport::{HttpConfig, Route},
};

const HOUR: Duration = Duration::from_secs(3600);

/// A server with a route that reads its body.
fn reading() -> FastMCP {
    let echo = post(|body: Bytes| async { body });
    server().route(Route::new("/echo", echo))
}

fn impatient() -> HttpConfig {
    HttpConfig::default().request_body_timeout(Duration::from_millis(50))
}

/// Everything the server at `address` sends a client that sends `request`
/// and then nothing more, until the server closes the connection.
async fn answer(address: SocketAddr, request: &str) -> String {
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    answer
}

/// A POST to `path` whose body stops one byte short of its length.
fn unfinished(path: &str) -> String {
    format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\n\r\nfour")
}

/// What `mcp` answers `request` with, served by `serve_http`.
async fn served(mcp: FastMCP, config: HttpConfig, request: &str) -> String {
    let listener = listener().await;
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let serving = tokio::spawn(async move {
        let shutdown = async move { drop(stopped.await) };
        mcp.serve_http(listener, config, shutdown).await
    });
    let answer = answer(address, request).await;
    stop.send(()).unwrap();
    serving.await.unwrap().unwrap();
    answer
}

/// What `mcp` answers `request` with, mounted in an axum application.
async fn mounted(mcp: FastMCP, config: HttpConfig, request: &str) -> String {
    let listener = listener().await;
    let address = listener.local_addr().unwrap();
    let app = Router::new()
        .route_service("/mcp", mcp.http_service_with(&config).unwrap())
        .merge(mcp.custom_routes(&config).unwrap());
    let serving = tokio::spawn(axum::serve(listener, app).into_future());
    let answer = answer(address, request).await;
    serving.abort();
    answer
}

#[rstest]
#[tokio::test]
async fn a_body_that_never_finishes_ends_at_the_timeout(
    #[values(true, false)] mount: bool,
    #[values(("/mcp", "408 Request Timeout"), ("/echo", "400 Bad Request"))] case: (&str, &str),
) {
    let (path, status) = case;
    let request = unfinished(path);

    let answer = if mount {
        mounted(reading(), impatient(), &request).await
    } else {
        served(reading(), impatient(), &request).await
    };

    assert!(
        answer.starts_with(&format!("HTTP/1.1 {status}")),
        "{answer}"
    );
}

#[test]
#[should_panic(expected = "request_body_timeout must not be zero")]
fn a_body_timeout_of_zero_is_refused() {
    let _ = HttpConfig::default().request_body_timeout(Duration::ZERO);
}

// The default body timeout is far longer than this test may take, so the
// answer shows that the server did not wait for the body.
#[tokio::test]
async fn a_body_without_a_valid_token_is_refused_unread() {
    let mcp = server().auth(TableProvider::default());

    let answer = served(mcp, HttpConfig::default(), &unfinished("/mcp")).await;

    assert!(answer.starts_with("HTTP/1.1 401 Unauthorized"), "{answer}");
}

#[tokio::test(start_paused = true)]
async fn headers_that_never_finish_close_the_connection() {
    let request = "POST /mcp HTTP/1.1\r\nHost: localhost\r\nX-Slow: ";

    assert_eq!(served(server(), HttpConfig::default(), request).await, "");
}

/// A POST of the MCP request `method`, on a connection for it alone.
fn call(method: &str, name: &str, mut params: Value) -> String {
    params["_meta"] = meta();
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).to_string();
    format!(
        "POST /mcp HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Type: application/json\r\nAccept: application/json, text/event-stream\r\n\
         MCP-Protocol-Version: 2026-07-28\r\nMcp-Method: {method}\r\n{name}\
         Content-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

#[tokio::test(start_paused = true)]
async fn a_slow_call_is_not_cut_off() {
    let slow = Tool::new("slow", |_: Context, n: Numbers| async move {
        tokio::time::sleep(HOUR).await;
        n.a + n.b
    });
    let params = json!({"name": "slow", "arguments": {"a": 2, "b": 3}});
    let request = call("tools/call", "Mcp-Name: slow\r\n", params);

    let answer = served(server().tool(slow), HttpConfig::default(), &request).await;

    assert!(answer.starts_with("HTTP/1.1 200 OK"), "{answer}");
    assert!(answer.contains(r#""text":"5""#), "{answer}");
}

#[tokio::test(start_paused = true)]
async fn an_open_listen_stream_is_not_cut_off() {
    let mcp = server();
    let handle = mcp.handle();
    let params = json!({"notifications": {"toolsListChanged": true}});
    let request = call("subscriptions/listen", "", params);
    let listener = listener().await;
    let address = listener.local_addr().unwrap();
    let serving = tokio::spawn(async move {
        let forever = std::future::pending();
        mcp.serve_http(listener, HttpConfig::default(), forever)
            .await
    });
    let mut stream = BufReader::new(TcpStream::connect(address).await.unwrap());
    stream.write_all(request.as_bytes()).await.unwrap();
    until(&mut stream, "notifications/subscriptions/acknowledged").await;

    tokio::time::sleep(HOUR).await;
    handle.notify_tools_changed();
    until(&mut stream, "notifications/tools/list_changed").await;
    serving.abort();
}

/// Reads the lines of `stream` until one contains `text`.
async fn until(stream: &mut BufReader<TcpStream>, text: &str) {
    let mut line = String::new();
    while !line.contains(text) {
        line.clear();
        let read = stream.read_line(&mut line).await.unwrap();
        assert_ne!(read, 0, "the stream ended before {text}");
    }
}
