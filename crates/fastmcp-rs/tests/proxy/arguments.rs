//! A proxied tool's arguments and result cross the proxy as they are:
//! checking them against the backend's schemas is for the backend and the
//! client, as in Python `FastMCP`.

use super::connect;
use fastmcp::{
    Context, FastMCP, create_proxy,
    middleware::{Middleware, Next, RequestError},
    protocol::{self, CallToolRequestParams, CallToolResponse, JsonObject},
    providers::Provider,
    proxy::ProxyProvider,
    tools::Tool,
    transforms::{ArgTransform, ToolTransform, ToolTransformConfig, Transformed},
};
use rstest::rstest;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    future::ready,
    sync::{Arc, Mutex},
};

#[derive(Deserialize, JsonSchema)]
#[expect(dead_code, reason = "the tools read none of their arguments")]
struct Limited {
    n: i64,
    #[serde(default)]
    limit: i64,
}

/// Records the arguments of each call as they arrive, before the tool
/// checks them.
#[derive(Clone, Default)]
struct Received(Arc<Mutex<Vec<String>>>);

impl Middleware for Received {
    async fn on_call_tool(
        &self,
        params: CallToolRequestParams,
        ctx: Context,
        next: Next<CallToolRequestParams, CallToolResponse>,
    ) -> Result<CallToolResponse, RequestError> {
        let arguments = json!(params.arguments).to_string();
        self.0.lock().unwrap().push(arguments);
        next.run(params, ctx).await
    }
}

#[rstest]
#[case::text_for_an_integer(json!("5"), "\"5\"")]
#[case::whole_float(json!(1.0), "1.0")]
#[case::largest_integer(json!(u64::MAX), "18446744073709551615")]
#[case::smallest_integer(json!(i64::MIN), "-9223372036854775808")]
#[case::past_a_floats_precision(json!(9_007_199_254_740_993_i64), "9007199254740993")]
#[tokio::test]
async fn arguments_reach_the_backend_as_the_client_sent_them(
    #[case] n: Value,
    #[case] received: &str,
) {
    let tool = Tool::new("limited", |_: Context, _: Limited| async {});
    let seen = Received::default();
    let backend = FastMCP::new("backend").tool(tool).middleware(seen.clone());
    let client = connect(&create_proxy(connect(&backend).await)).await;
    client.list_tools().await.unwrap();

    client
        .call_tool_raw("limited", json!({ "n": n }))
        .await
        .unwrap();

    // The default of the argument left out is not filled in either.
    assert_eq!(*seen.0.lock().unwrap(), [format!(r#"{{"n":{received}}}"#)]);
    client.close().await.unwrap();
}

#[tokio::test]
async fn a_result_that_breaks_the_output_schema_reaches_the_client() {
    let schema = json!({
        "type": "object",
        "properties": {"result": {"type": "integer"}},
        "required": ["result"],
        "x-fastmcp-wrap-result": true,
    });
    let tool = Tool::new("broken", |_: Context, _: JsonObject| async { "text" });
    let backend = FastMCP::new("backend").tool(tool.output_schema(schema));
    let client = connect(&create_proxy(connect(&backend).await)).await;
    client.list_tools().await.unwrap();

    let result = client.call_tool_raw("broken", json!({})).await;

    let structured = result.unwrap().structured_content;
    assert_eq!(structured, Some(json!({"result": "text"})));
    client.close().await.unwrap();
}

/// Arguments that say they are integers and take anything.
#[derive(Deserialize, JsonSchema)]
#[expect(dead_code, reason = "the tool reads none of its arguments")]
struct Lenient {
    #[schemars(with = "i64")]
    n: Value,
    #[serde(default = "ten")]
    #[schemars(with = "i64")]
    limit: Value,
}

fn ten() -> Value {
    json!(10)
}

/// A backend whose tool `echo` checks less than its schema says, and the
/// arguments that reach it.
fn lenient() -> (FastMCP, Received) {
    let echo = Tool::new("echo", |_: Context, _: Lenient| async { "echoed" });
    let received = Received::default();
    let backend = FastMCP::new("backend").tool(echo);
    (backend.middleware(received.clone()), received)
}

fn transform(config: ToolTransformConfig) -> ToolTransform {
    ToolTransform::new([("echo", config)]).unwrap()
}

/// The proxy with `transform` on the server, on the provider, or above a
/// server that mounts the proxy.
fn on_the_server(proxy: ProxyProvider, transform: ToolTransform) -> FastMCP {
    let front = FastMCP::new("front").add_provider(proxy, None);
    front.add_transform(transform)
}

fn on_the_provider(proxy: ProxyProvider, transform: ToolTransform) -> FastMCP {
    let changed = Transformed::new(proxy).with(transform);
    FastMCP::new("front").add_provider(changed, None)
}

fn above_a_mount(proxy: ProxyProvider, transform: ToolTransform) -> FastMCP {
    let child = FastMCP::new("child").add_provider(proxy, None);
    let front = FastMCP::new("front").add_transform(transform);
    front.mount(&child, None)
}

fn above_a_changed_provider(proxy: ProxyProvider, transform: ToolTransform) -> FastMCP {
    on_the_provider(
        proxy,
        ToolTransform::new([("other", ToolTransformConfig::new())]).unwrap(),
    )
    .add_transform(transform)
}

/// The transform maps the names it knows and adds the defaults it was
/// given.  The backend enforces its own schema.
#[rstest]
#[case::nothing_changed(ToolTransformConfig::new(), json!({"n": "5"}), r#"{"n":"5"}"#)]
#[case::a_new_name_and_default(
    ToolTransformConfig::new()
        .argument("n", ArgTransform::new().name("count"))
        .argument("limit", ArgTransform::new().default(json!(3))),
    json!({"count": "5"}),
    r#"{"limit":3,"n":"5"}"#
)]
#[case::the_default_is_replaced(
    ToolTransformConfig::new().argument("limit", ArgTransform::new().default(json!(3))),
    json!({"n": 5, "limit": "4"}),
    r#"{"limit":"4","n":5}"#
)]
#[tokio::test]
async fn a_transform_leaves_a_proxied_tools_values_to_the_backend(
    #[case] config: ToolTransformConfig,
    #[case] sent: Value,
    #[case] arrived: &str,
    #[values(
        on_the_server,
        on_the_provider,
        above_a_mount,
        above_a_changed_provider
    )]
    front: fn(ProxyProvider, ToolTransform) -> FastMCP,
) {
    let (backend, received) = lenient();
    let proxy = ProxyProvider::new(connect(&backend).await);
    let client = connect(&front(proxy, transform(config))).await;

    client.call_tool("echo", sent).await.unwrap();

    let received = received.0.lock().unwrap().clone();
    let received: Vec<Value> = (received.iter())
        .map(|arguments| serde_json::from_str(arguments).unwrap())
        .collect();
    assert_eq!(received, [serde_json::from_str::<Value>(arrived).unwrap()]);
    client.close().await.unwrap();
}

#[rstest]
#[case::an_unknown_argument(
    ToolTransformConfig::new(),
    json!({"n": 5, "x": 1}),
    "Got unexpected keyword argument(s): x"
)]
#[case::a_missing_argument(
    ToolTransformConfig::new(),
    json!({}),
    "Missing required argument(s): n"
)]
#[case::a_new_type(
    ToolTransformConfig::new().argument(
        "limit",
        ArgTransform::new().schema(serde_json::from_value(json!({"type": "string"})).unwrap())
    ),
    json!({"n": "5", "limit": "4"}),
    "invalid arguments: "
)]
#[case::a_function(
    ToolTransformConfig::new().function(|_, arguments, forward| async move {
        forward.call(arguments).await
    }),
    json!({"n": "5"}),
    "invalid arguments: "
)]
#[tokio::test]
async fn a_transform_of_a_proxied_tool_checks_what_it_changes(
    #[case] config: ToolTransformConfig,
    #[case] sent: Value,
    #[case] refusal: &str,
) {
    let (backend, received) = lenient();
    let proxy = ProxyProvider::new(connect(&backend).await);
    let client = connect(&on_the_server(proxy, transform(config))).await;

    let refused = client.call_tool("echo", sent).await.unwrap_err();

    assert!(refused.to_string().contains(refusal), "{refused}");
    assert!(received.0.lock().unwrap().is_empty());
    client.close().await.unwrap();
}

/// A tool of the server's own keeps its checks under the same transform.
#[tokio::test]
async fn a_transform_still_checks_a_tool_of_the_servers_own() {
    let (backend, _) = lenient();
    let front = backend.add_transform(transform(ToolTransformConfig::new()));
    let client = connect(&front).await;

    let refused = client.call_tool("echo", json!({"n": "5"})).await;

    let refused = refused.unwrap_err().to_string();
    assert!(refused.contains("invalid arguments: "), "{refused}");
    client.close().await.unwrap();
}

/// The names the parent gives a proxied tool do not hide that it is one.
#[rstest]
#[case::a_namespace([("other", "other")], "child_echo")]
#[case::a_new_name([("echo", "say")], "child_say")]
#[tokio::test]
async fn a_tool_of_a_mounted_proxy_keeps_its_arguments_under_another_name(
    #[case] renamed: [(&str, &str); 1],
    #[case] name: &str,
) {
    let (backend, received) = lenient();
    let proxy = ProxyProvider::new(connect(&backend).await);
    let child = FastMCP::new("child").add_provider(proxy, None);
    let unchanged = ToolTransform::new([(name, ToolTransformConfig::new())]).unwrap();
    let front = FastMCP::new("front").add_transform(unchanged);
    let front = front.mount_with_tool_names(&child, Some("child"), renamed);
    let client = connect(&front).await;

    client.call_tool(name, json!({"n": "5"})).await.unwrap();

    assert_eq!(*received.0.lock().unwrap(), [r#"{"n":"5"}"#]);
    client.close().await.unwrap();
}

/// A provider that runs its tool itself.
struct Local;

impl Provider for Local {
    fn list_tools(
        &self,
        _: &Context,
    ) -> impl Future<Output = Result<Vec<protocol::Tool>, RequestError>> + Send {
        let schema = json!({"type": "object", "properties": {"n": {"type": "integer"}}});
        let schema: JsonObject = serde_json::from_value(schema).unwrap();
        ready(Ok(vec![protocol::Tool::new("local", "Local", schema)]))
    }
}

#[tokio::test]
async fn a_transform_checks_the_arguments_of_a_provider_that_is_no_proxy() {
    let (backend, received) = lenient();
    let names = ["local", "echo"].map(|name| (name, ToolTransformConfig::new()));
    let front = FastMCP::new("front")
        .add_provider(Local, None)
        .add_provider(ProxyProvider::new(connect(&backend).await), None)
        .add_transform(ToolTransform::new(names).unwrap());
    let client = connect(&front).await;

    client.call_tool("echo", json!({"n": "5"})).await.unwrap();
    let refused = client.call_tool("local", json!({"n": "five"})).await;

    let refused = refused.unwrap_err().to_string();
    assert!(refused.contains("integer"), "{refused}");
    assert_eq!(received.0.lock().unwrap().len(), 1);
    client.close().await.unwrap();
}
