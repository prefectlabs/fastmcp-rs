use std::sync::Arc;

use rstest::rstest;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::{ArgTransform, Shape, ToolTransform, ToolTransformConfig};
use crate::{
    Context, FastMCP, RequestSnapshot,
    protocol::{self, JsonObject},
    server::logs::Logs,
    tools::Tool,
    transforms::{ServedTool, Transform},
};

fn object(value: Value) -> JsonObject {
    value.as_object().cloned().unwrap_or_default()
}

/// A tool whose `point` argument's type is in `$defs`.
fn located() -> protocol::Tool {
    let schema = json!({
        "type": "object",
        "properties": {
            "point": {"$ref": "#/$defs/Point", "default": {"x": 0}},
            "label": {"type": "string"},
        },
        "required": ["label"],
        "$defs": {"Point": {"type": "object", "properties": {"x": {"type": "integer"}}}},
    });
    protocol::Tool::new_with_raw("locate", None, Arc::new(object(schema)))
}

#[rstest]
#[case::kept(ArgTransform::new(), json!(["Point"]))]
#[case::hidden(ArgTransform::new().hide(), json!(null))]
#[case::retyped(
    ArgTransform::new().schema(object(json!({"$ref": "#/$defs/Spot", "$defs": {"Spot": {"type": "string"}}}))),
    json!(["Spot"])
)]
fn defs_follow_the_arguments_that_use_them(#[case] point: ArgTransform, #[case] defs: Value) {
    let config = ToolTransformConfig::new().argument("point", point);

    let shape = Shape::new(&config, &located()).ok();
    let schema = shape.map(|shape| Value::Object((*shape.definition.input_schema).clone()));
    let names = schema
        .as_ref()
        .and_then(|schema| schema["$defs"].as_object())
        .map(|defs| defs.keys().cloned().collect::<Vec<_>>());

    assert_eq!(serde_json::to_value(names).unwrap(), defs);
}

#[test]
fn an_identical_def_from_a_new_type_is_no_collision() {
    let same = json!({"$ref": "#/$defs/Point", "$defs": {"Point": {"type": "object", "properties": {"x": {"type": "integer"}}}}});
    let config =
        ToolTransformConfig::new().argument("point", ArgTransform::new().schema(object(same)));

    assert!(Shape::new(&config, &located()).is_ok());
}

#[test]
fn a_tool_without_properties_has_none() {
    let bare = protocol::Tool::new_with_raw("bare", None, Arc::new(JsonObject::new()));

    let shape = Shape::new(&ToolTransformConfig::new().name("b"), &bare).ok();
    let schema = shape.map(|shape| Value::Object((*shape.definition.input_schema).clone()));

    assert_eq!(
        schema,
        Some(
            json!({"type": "object", "properties": {}, "required": [], "additionalProperties": false})
        )
    );
}

fn detached(server: &FastMCP) -> Context {
    let snapshot: RequestSnapshot = serde_json::from_value(json!({
        "requestId": 1,
        "method": "tools/list",
        "meta": {},
        "httpHeaders": null,
        "accessToken": null,
    }))
    .unwrap_or_else(|error| panic!("{error}"));
    Context::detached(&server.handle(), snapshot, (), CancellationToken::new())
        .unwrap_or_else(|error| panic!("{error}"))
}

#[tokio::test]
async fn a_config_that_cannot_apply_is_logged_once() {
    let (logs, _guard) = Logs::capture();
    let tool = ServedTool::from(Tool::new("t", |_: Context, _: JsonObject| async { "ran" }));
    let transform = ToolTransform::new([(
        "t",
        ToolTransformConfig::new().argument("missing", ArgTransform::new()),
    )])
    .unwrap_or_else(|error| panic!("{error}"));
    let ctx = detached(&FastMCP::new("s"));

    let first = transform.list_tools(vec![tool.clone()], &ctx).await;
    let second = transform.list_tools(vec![tool], &ctx).await;

    assert_eq!(
        (
            first.map(|tools| tools.len()).ok(),
            second.map(|tools| tools.len()).ok(),
            logs.messages()
        ),
        (
            Some(0),
            Some(0),
            vec!["a tool transform cannot apply, so the tool is hidden".to_owned()]
        )
    );
}

#[test]
fn debug_shows_whether_a_function_is_set() {
    let config = ToolTransformConfig::new().function(|_, _, forward: super::Forward| async move {
        forward.call(JsonObject::new()).await
    });

    let shown = format!("{config:?}");

    assert!(shown.contains("function: true"), "{shown}");
}
