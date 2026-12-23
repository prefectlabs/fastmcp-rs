use super::connect;
use fastmcp::{
    Context, FastMCP, create_proxy, protocol::JsonObject, proxy::ProxyCommand, tools::Tool,
};
use serde_json::json;
use std::{io::Write, process::Command, time::Duration};

#[tokio::test]
#[expect(clippy::print_stdout, reason = "the fixture serves MCP on stdout")]
#[expect(clippy::exit, reason = "the fixture exits in the middle of a call")]
async fn stdio_backend() {
    if std::env::var_os("FASTMCP_TEST_BACKEND").is_none() {
        return;
    }
    // End the test harness's status line before writing MCP messages.
    println!();
    let backend = FastMCP::new("stdio").tool(Tool::new(
        "environment",
        |_: Context, _: JsonObject| async {
            format!(
                "{}:{}:{}",
                std::process::id(),
                std::env::var("FASTMCP_TEST_BACKEND").unwrap(),
                std::env::var_os("CARGO_MANIFEST_DIR").is_some()
            )
        },
    ));
    // Answers with one byte more than the proxy's client reads.
    let backend = backend.tool(Tool::new("flood", |_: Context, _: JsonObject| async {
        "x".repeat(16 * 1024 * 1024 + 1)
    }));
    // Notes that it ran, then exits without an answer.
    let backend = backend.tool(Tool::new("crash", |_: Context, _: JsonObject| async {
        let runs = std::env::var("FASTMCP_TEST_RUNS").unwrap();
        let runs = std::fs::File::options()
            .create(true)
            .append(true)
            .open(runs);
        writeln!(runs.unwrap(), "ran").unwrap();
        std::process::exit(1);
        #[expect(unreachable_code, reason = "gives the handler its type")]
        ""
    }));
    backend.run_stdio().await.unwrap();
}

#[tokio::test]
async fn command_reuses_one_program_with_a_limited_environment() {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "targets::stdio_backend", "--nocapture"])
        .env("FASTMCP_TEST_BACKEND", "east")
        .current_dir(".");
    let proxy = create_proxy(command);
    let client = connect(&proxy).await;
    let first = client.call_tool("environment", json!({})).await.unwrap();
    let second = client.call_tool("environment", json!({})).await.unwrap();
    assert!(first.text().unwrap().ends_with(":east:false"));
    assert_eq!(first.text(), second.text());
    client.close().await.unwrap();
}

/// Kills the program and returns once it is gone.  Nothing here awaits, so
/// on a single-threaded runtime the proxy has not seen the exit yet.
#[cfg(unix)]
fn kill(pid: &str) {
    let killed = Command::new("kill").args(["-9", pid]).status().unwrap();
    assert!(killed.success());
    let state = || {
        let listed = Command::new("ps").args(["-o", "stat=", "-p", pid]).output();
        String::from_utf8(listed.unwrap().stdout).unwrap()
    };
    // The proxy has not reaped its child, so a dead one stays as a zombie.
    while !matches!(state().trim().chars().next(), None | Some('Z')) {}
}

#[cfg(unix)]
#[rstest::rstest]
#[case::calling(Duration::from_secs(300))]
#[case::listing_first(Duration::ZERO)]
#[tokio::test]
async fn the_first_request_after_an_idle_program_exits_starts_it_again(#[case] ttl: Duration) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "targets::stdio_backend", "--nocapture"])
        .env("FASTMCP_TEST_BACKEND", "east");
    let provider = fastmcp::proxy::ProxyProvider::new(command).cache_ttl(ttl);
    let proxy = FastMCP::new("front").add_provider(provider, None);
    let client = connect(&proxy).await;
    let first = client.call_tool("environment", json!({})).await.unwrap();
    let pid = first.text().unwrap().split(':').next().unwrap();

    kill(pid);
    let second = client.call_tool("environment", json!({})).await.unwrap();

    assert!(second.text().unwrap().ends_with(":east:false"));
    assert_ne!(first.text(), second.text());
    client.close().await.unwrap();
}

/// The idle program's exit moves the request to a new program, which reads
/// it and exits.  It may have acted on the request, so that is the last try.
#[cfg(unix)]
#[tokio::test]
async fn a_request_that_reached_a_program_is_never_sent_again() {
    let dir = tempfile::tempdir().unwrap();
    let runs = dir.path().join("runs");
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "targets::stdio_backend", "--nocapture"])
        .env("FASTMCP_TEST_BACKEND", "east")
        .env("FASTMCP_TEST_RUNS", &runs);
    let client = connect(&create_proxy(command)).await;
    let first = client.call_tool("environment", json!({})).await.unwrap();
    // The lookup of the tool is a request too, so it comes before the kill.
    client.list_tools().await.unwrap();

    kill(first.text().unwrap().split(':').next().unwrap());
    let crashed = client.call_tool("crash", json!({})).await;

    assert!(crashed.is_err());
    assert_eq!(std::fs::read_to_string(runs).unwrap(), "ran\n");
    client.close().await.unwrap();
}

#[tokio::test]
async fn an_answer_too_large_to_read_does_not_cost_the_program() {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "targets::stdio_backend", "--nocapture"])
        .env("FASTMCP_TEST_BACKEND", "east");
    let client = connect(&create_proxy(command)).await;
    let first = client.call_tool("environment", json!({})).await.unwrap();

    client.call_tool("flood", json!({})).await.unwrap_err();

    let second = client.call_tool("environment", json!({})).await.unwrap();
    assert_eq!(first.text(), second.text());
    client.close().await.unwrap();
}

/// The delays before the last of these starts would add up to minutes, so
/// a slow machine does not reach it either.
#[tokio::test]
async fn a_program_that_exits_during_every_request_is_not_started_for_each() {
    let dir = tempfile::tempdir().unwrap();
    let runs = dir.path().join("runs");
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "targets::stdio_backend", "--nocapture"])
        .env("FASTMCP_TEST_BACKEND", "east")
        .env("FASTMCP_TEST_RUNS", &runs);
    let client = connect(&create_proxy(command)).await;
    client.list_tools().await.unwrap();

    for _ in 0..12 {
        client.call_tool("crash", json!({})).await.unwrap_err();
    }

    // The first exit starts the program again at once.
    let ran = std::fs::read_to_string(runs).unwrap().lines().count();
    assert!((2..12).contains(&ran), "it ran {ran} times");
    client.close().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn discovery_does_not_wait_for_a_hung_program_and_startup_is_bounded() {
    let mut command = Command::new("sleep");
    command.arg("60");
    let proxy = create_proxy(ProxyCommand::new(command).start_timeout(Duration::from_millis(75)));
    let client = tokio::time::timeout(Duration::from_secs(2), connect(&proxy))
        .await
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(2), client.list_tools())
        .await
        .unwrap();
    assert_eq!(result.unwrap(), []);
    client.close().await.unwrap();
}

#[cfg(feature = "http-client")]
#[tokio::test]
async fn url_validation_is_lazy() {
    let proxy = create_proxy("file:///not-http");
    let client = connect(&proxy).await;
    assert_eq!(client.list_tools().await.unwrap(), []);
    client.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn failed_program_starts_back_off_without_waiting() {
    use fastmcp::{providers::Provider, proxy::ProxyProvider};
    let mut command = Command::new("nonexistent-fastmcp-program");
    command.env_remove("HOME").env("TEST", "private");
    let target = ProxyCommand::new(command);
    assert!(!format!("{target:?}").contains("private"));
    let proxy = ProxyProvider::new(target);
    let ctx = super::catalogs::context("tools/list", "one");
    let failure = async || proxy.list_tools(&ctx).await.unwrap_err().to_string();

    // The first failure may be a passing one, so the next start is at once.
    assert!(!failure().await.contains("retry in"));
    assert!(!failure().await.contains("retry in"));
    assert!(failure().await.contains("retry in 100ms"));
    tokio::time::advance(Duration::from_millis(100)).await;
    assert!(!failure().await.contains("retry in"));
    assert!(failure().await.contains("retry in 200ms"));
}

#[tokio::test]
async fn invalid_program_environment_names_are_refused() {
    use fastmcp::{providers::Provider, proxy::ProxyProvider};
    let mut command = Command::new("unused");
    command.env("A=B", "bad");
    let proxy = ProxyProvider::new(command);
    let ctx = super::catalogs::context("tools/list", "one");
    assert!(
        proxy
            .list_tools(&ctx)
            .await
            .unwrap_err()
            .to_string()
            .contains("environment key")
    );
}

#[cfg(unix)]
#[tokio::test]
async fn stopping_a_provider_cancels_a_pending_start() {
    use fastmcp::{providers::Provider, proxy::ProxyProvider};
    use tokio::time::timeout;
    let mut command = Command::new("sleep");
    command.arg("10");
    let proxy = ProxyProvider::new(command);
    let ctx = super::catalogs::context("tools/list", "one");
    let pending = proxy.list_tools(&ctx);
    tokio::pin!(pending);
    assert!(
        timeout(Duration::from_millis(50), &mut pending)
            .await
            .is_err()
    );
    let (listed, ()) = timeout(Duration::from_secs(1), async {
        tokio::join!(pending, proxy.stop())
    })
    .await
    .unwrap();
    assert!(listed.is_err());
}
