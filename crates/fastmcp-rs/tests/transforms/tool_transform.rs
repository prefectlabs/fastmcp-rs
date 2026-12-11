//! `ToolTransform`: renamed and reshaped tools and arguments.

use fastmcp::{
    Context, FastMCP,
    auth::restrict_tag,
    protocol::{CallToolResponse, CallToolResult, ContentBlock, JsonObject, ToolAnnotations},
    tools::{Tool, ToolError},
    transforms::{ArgTransform, ToolTransform, ToolTransformConfig, ToolTransformError},
};
use rstest::rstest;
use serde_json::{Value, json};

use super::{connect, text, tool_names};

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct Search {
    /// The words to look for.
    q: String,
    #[serde(default = "ten")]
    limit: i64,
    debug: bool,
}

fn ten() -> i64 {
    10
}

fn search() -> Tool {
    Tool::new("search", |_: Context, args: Search| async move {
        format!("q={} limit={} debug={}", args.q, args.limit, args.debug)
    })
    .description("Search.")
}

fn server(configs: Vec<(&str, ToolTransformConfig)>) -> FastMCP {
    FastMCP::new("s")
        .tool(search())
        .add_transform(ToolTransform::new(configs).unwrap())
}

fn find_products() -> ToolTransformConfig {
    ToolTransformConfig::new()
        .name("find_products")
        .description("Find products by name.")
        .argument("q", ArgTransform::new().name("query"))
        .argument("debug", ArgTransform::new().hide().default(json!(true)))
}

async fn listed(server: &FastMCP) -> Value {
    let client = connect(server).await;
    let tools = client.list_tools().await.unwrap();
    client.close().await.unwrap();
    serde_json::to_value(tools).unwrap()
}

async fn called(server: &FastMCP, name: &str, arguments: Value) -> String {
    let client = connect(server).await;
    let result = client.call_tool_raw(name, arguments).await;
    client.close().await.unwrap();
    match result {
        Ok(result) => text(&result),
        Err(error) => error.to_string(),
    }
}

#[tokio::test]
async fn a_changed_tool_is_listed_with_its_new_name_and_schema() {
    let tools = listed(&server(vec![("search", find_products())])).await;
    let tool = &tools[0];

    assert_eq!(
        (&tool["name"], &tool["description"], &tool["inputSchema"]),
        (
            &json!("find_products"),
            &json!("Find products by name."),
            &json!({
                "type": "object",
                "properties": {
                    "limit": {"type": "integer", "format": "int64", "default": 10},
                    "query": {"type": "string", "description": "The words to look for."},
                },
                "required": ["query"],
                "additionalProperties": false,
            })
        )
    );
}

#[rstest]
#[case::renamed("find_products", json!({"query": "lamp"}), "q=lamp limit=10 debug=true")]
#[case::default_given("find_products", json!({"query": "lamp", "limit": 3}), "q=lamp limit=3 debug=true")]
#[case::old_name("search", json!({"q": "lamp"}), "unknown tool: search (-32602)")]
#[case::unexpected(
    "find_products",
    json!({"query": "lamp", "q": "x", "debug": false}),
    "Got unexpected keyword argument(s): debug, q"
)]
#[case::missing("find_products", json!({}), "Missing required argument(s): query")]
#[case::wrong_type(
    "find_products",
    json!({"query": 3}),
    "invalid arguments: \"query\" must be a string, not 3"
)]
#[tokio::test]
async fn a_call_reaches_the_tool_by_its_new_names(
    #[case] name: &str,
    #[case] arguments: Value,
    #[case] expected: &str,
) {
    let server = server(vec![("search", find_products())]);

    assert_eq!(called(&server, name, arguments).await, expected);
}

#[rstest]
#[case::hidden_required(
    ToolTransformConfig::new().argument("q", ArgTransform::new().hide()),
)]
#[case::unknown_argument(ToolTransformConfig::new().argument("nope", ArgTransform::new()))]
#[case::duplicate_argument(
    ToolTransformConfig::new().argument("q", ArgTransform::new().name("limit")),
)]
#[case::defs_collision(
    ToolTransformConfig::new()
        .argument("q", ArgTransform::new().schema(object(json!({"$defs": {"A": {"type": "string"}}}))))
        .argument("limit", ArgTransform::new().schema(object(json!({"$defs": {"A": {"type": "integer"}}})))),
)]
#[tokio::test]
async fn a_config_that_cannot_apply_hides_the_tool(#[case] config: ToolTransformConfig) {
    let server = server(vec![("search", config)]);

    let tools = listed(&server).await;
    let call = called(&server, "search", json!({"q": "x", "debug": true})).await;

    assert_eq!(
        (tools, call.as_str()),
        (json!([]), "unknown tool: search (-32602)")
    );
}

#[tokio::test]
async fn a_hidden_tools_new_name_reaches_the_tool_that_has_it() {
    let failing = ToolTransformConfig::new()
        .name("other")
        .argument("q", ArgTransform::new().hide());
    let server = server(vec![("search", failing)]).tool(echo("other"));

    let names = {
        let client = connect(&server).await;
        let names = tool_names(&client).await;
        client.close().await.unwrap();
        names
    };

    assert_eq!(
        (names, called(&server, "other", json!({})).await),
        (vec!["other".to_owned()], "other".to_owned())
    );
}

fn echo(name: &str) -> Tool {
    let reply = name.to_owned();
    Tool::new(name, move |_: Context, _: JsonObject| {
        let reply = reply.clone();
        async move { reply }
    })
}

fn object(value: Value) -> JsonObject {
    value.as_object().cloned().unwrap()
}

#[rstest]
#[case::required(
    ArgTransform::new().required(),
    json!({"type": "integer", "format": "int64"}),
    json!(["limit", "q"])
)]
#[case::schema_keeps_the_description(
    ArgTransform::new().description("How many.").schema(object(json!({"type": "number", "description": "x"}))),
    json!({"type": "number", "description": "How many.", "default": 10}),
    json!(["q"])
)]
#[case::examples(
    ArgTransform::new().examples(json!([5])),
    json!({"type": "integer", "format": "int64", "default": 10, "examples": [5]}),
    json!(["q"])
)]
#[tokio::test]
async fn an_argument_transform_changes_the_schema(
    #[case] limit: ArgTransform,
    #[case] property: Value,
    #[case] required: Value,
) {
    let config = ToolTransformConfig::new()
        .argument("limit", limit)
        .argument("debug", ArgTransform::new().hide().default(json!(false)));
    let tools = listed(&server(vec![("search", config)])).await;
    let schema = &tools[0]["inputSchema"];

    assert_eq!(
        (&schema["properties"]["limit"], &schema["required"]),
        (&property, &required)
    );
}

#[tokio::test]
async fn a_hidden_argument_gets_its_factorys_value_on_each_call() {
    let counter = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flip = std::sync::Arc::clone(&counter);
    let config = ToolTransformConfig::new().argument(
        "debug",
        ArgTransform::new().hide().default_factory(move || {
            json!(!flip.fetch_xor(true, std::sync::atomic::Ordering::SeqCst))
        }),
    );
    let server = server(vec![("search", config)]);

    let first = called(&server, "search", json!({"q": "a"})).await;
    let second = called(&server, "search", json!({"q": "a"})).await;

    assert_eq!(
        [first, second],
        ["q=a limit=10 debug=true", "q=a limit=10 debug=false"]
    );
}

#[rstest]
#[case::forwarded(json!({"query": "LAMP"}), "q=lamp limit=10 debug=true")]
#[case::raw(json!({"query": "raw"}), "q=raw limit=1 debug=false")]
#[case::refused(json!({"query": "bad"}), "Got unexpected keyword argument(s): nope")]
#[tokio::test]
async fn a_function_answers_in_place_of_the_tool(#[case] arguments: Value, #[case] expected: &str) {
    let config = find_products().function(
        |_: Context, mut arguments: JsonObject, forward| async move {
            match arguments["query"].as_str() {
                Some("raw") => {
                    let raw = json!({"q": "raw", "limit": 1, "debug": false});
                    forward.call_raw(object(raw)).await
                }
                Some("bad") => forward.call(object(json!({"nope": 1}))).await,
                _ => {
                    let query = arguments["query"].as_str().unwrap().to_lowercase();
                    arguments.insert("query".to_owned(), json!(query));
                    forward.call(arguments).await
                }
            }
        },
    );
    let server = server(vec![("search", config)]);

    assert_eq!(called(&server, "find_products", arguments).await, expected);
}

#[tokio::test]
async fn a_function_can_answer_without_the_tool() {
    let config =
        ToolTransformConfig::new().function(|_: Context, _: JsonObject, forward| async move {
            let shown = format!("{forward:?}");
            let result = CallToolResult::success(vec![ContentBlock::text(shown)]);
            Ok(CallToolResponse::from(result))
        });
    let server = server(vec![("search", config)]);

    assert_eq!(
        called(&server, "search", json!({"q": "x", "debug": true})).await,
        "Forward { tool: \"search\", .. }"
    );
}

#[tokio::test]
async fn the_definitions_details_change() {
    let annotations = ToolAnnotations::new().read_only(true);
    let config = ToolTransformConfig::new()
        .title("Search things")
        .annotations(annotations)
        .output_schema(object(json!({"type": "object"})))
        .meta(object(json!({"team": "data"})))
        .tags(["catalog"]);
    let tools = listed(&server(vec![("search", config)])).await;

    assert_eq!(
        (
            &tools[0]["title"],
            &tools[0]["annotations"],
            &tools[0]["outputSchema"],
            &tools[0]["_meta"]
        ),
        (
            &json!("Search things"),
            &json!({"readOnlyHint": true}),
            &json!({"type": "object"}),
            &json!({"team": "data", "fastmcp": {"tags": ["catalog"]}})
        )
    );
}

#[rstest]
#[case::untagged(None, vec!["search"], "q=x limit=10 debug=true")]
#[case::tagged(Some("admin"), vec![], "unknown tool: search (-32602)")]
#[tokio::test]
async fn a_tag_the_transform_adds_reaches_the_tools_auth_checks(
    #[case] tag: Option<&str>,
    #[case] names: Vec<&str>,
    #[case] call: &str,
) {
    let guarded = search().auth(restrict_tag("admin", ["admin"]));
    let config = ToolTransformConfig::new().tags(tag);
    let server = FastMCP::new("s")
        .tool(guarded)
        .add_transform(ToolTransform::new([("search", config)]).unwrap());

    let listed = {
        let client = connect(&server).await;
        let listed = tool_names(&client).await;
        client.close().await.unwrap();
        listed
    };

    assert_eq!(
        (
            listed,
            called(&server, "search", json!({"q": "x", "debug": true})).await
        ),
        (
            names.into_iter().map(str::to_owned).collect(),
            call.to_owned()
        )
    );
}

#[tokio::test]
async fn a_masked_error_names_the_tool_the_client_called() {
    let failing = Tool::new("boom", |_: Context, _: JsonObject| async {
        Err::<String, _>(ToolError::from(std::io::Error::other("disk on fire")))
    });
    let config = ToolTransformConfig::new().name("kaboom");
    let server = FastMCP::new("s")
        .tool(failing)
        .mask_error_details(true)
        .add_transform(ToolTransform::new([("boom", config)]).unwrap());

    assert_eq!(
        called(&server, "kaboom", json!({})).await,
        "Error calling tool 'kaboom'"
    );
}

#[tokio::test]
async fn the_tool_keeps_its_name_before_the_transforms() {
    let server = server(vec![("search", find_products())]);
    let handle = server.handle();
    let ctx = {
        let snapshot = serde_json::from_value(json!({
            "requestId": 1, "method": "tools/call", "meta": {}, "httpHeaders": null, "accessToken": null,
        }))
        .unwrap();
        Context::detached(&handle, snapshot, (), fastmcp::CancellationToken::new()).unwrap()
    };

    let served = handle
        .served_tool("find_products", &ctx)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(served.name_before_transforms(), Some("search"));
}

#[rstest]
#[case::duplicate(
    vec![
        ("a", ToolTransformConfig::new().name("c")),
        ("b", ToolTransformConfig::new().name("c")),
    ],
    "ToolTransform has duplicate target name 'c': both 'a' and 'b' map to it"
)]
#[case::argument(
    vec![("a", ToolTransformConfig::new().argument("x", ArgTransform::new().hide().required()))],
    "tool 'a', argument 'x': a hidden argument cannot be required, since clients cannot give it"
)]
fn a_transform_that_contradicts_itself_is_refused(
    #[case] configs: Vec<(&str, ToolTransformConfig)>,
    #[case] message: &str,
) {
    let error: ToolTransformError = ToolTransform::new(configs).unwrap_err();

    assert_eq!(error.to_string(), message);
}
