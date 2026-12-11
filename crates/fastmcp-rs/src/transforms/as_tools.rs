//! [`PromptsAsTools`] and [`ResourcesAsTools`]: tools that list and read a
//! server's prompts and resources, for clients that call tools and nothing
//! else.

pub(super) mod json;
pub(super) mod nested;
mod prompts;
mod resources;

use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde_json::{Value, json};

pub use self::{prompts::PromptsAsTools, resources::ResourcesAsTools};
use crate::{
    Context, ProtocolError,
    middleware::RequestError,
    protocol::{self, CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock},
};

/// The definition of a tool a transform serves of its own.
pub(in crate::transforms) fn definition(
    name: &str,
    title: &str,
    description: &str,
    input_schema: Value,
    output_schema: Option<Value>,
) -> protocol::Tool {
    let object = |schema: Value| match schema {
        Value::Object(object) => object,
        _ => protocol::JsonObject::new(),
    };
    let mut tool = protocol::Tool::new_with_raw(
        name.to_owned(),
        Some(description.to_owned().into()),
        Arc::new(object(input_schema)),
    );
    tool.title = Some(title.to_owned());
    tool.output_schema = output_schema.map(|schema| Arc::new(object(schema)));
    tool
}

/// The output schema of a tool that answers with a string, as Python lists
/// it for a function that returns `str`.
pub(in crate::transforms) fn string_output() -> Value {
    json!({
        "properties": { "result": { "type": "string" } },
        "required": ["result"],
        "type": "object",
        "x-fastmcp-wrap-result": true,
    })
}

/// The schema of an optional object argument, as Python lists
/// `dict[str, Any] | None = None`: a client may send `null`.
pub(in crate::transforms) fn optional_object(description: &str) -> Value {
    json!({
        "anyOf": [{ "additionalProperties": true, "type": "object" }, { "type": "null" }],
        "default": null,
        "description": description,
    })
}

/// The result of a tool that answers with `text`, as Python sends a `str`:
/// a text block, and the same text wrapped as structured content.
pub(in crate::transforms) fn text_result(text: String) -> CallToolResponse {
    let mut result = CallToolResult::success(vec![ContentBlock::text(text.clone())]);
    result.structured_content = Some(json!({ "result": text }));
    let meta = json!({ "fastmcp": { "wrap_result": true } });
    result.meta = serde_json::from_value(meta).ok();
    CallToolResponse::Complete(result)
}

/// `response`, an input request from a prompt or a resource, as the
/// response of a tool call, which carries the same input request.  The
/// responses are converted through the wire form they share, which holds
/// for every kind of response the protocol may add, and fails for one that
/// is no input request.
pub(in crate::transforms) fn passed_on(
    response: impl Into<protocol::ServerResult>,
) -> Result<CallToolResponse, RequestError> {
    let value = serde_json::to_value(response.into()).unwrap_or_default();
    let input: protocol::InputRequiredResult = serde_json::from_value(value)
        .map_err(|error| RequestError::new(format!("not an input request: {error}")))?;
    Ok(CallToolResponse::InputRequired(input))
}

/// The call's arguments as `A`, where a missing `arguments` is an empty
/// object.
pub(in crate::transforms) fn arguments<A: DeserializeOwned>(
    params: &CallToolRequestParams,
) -> Result<A, RequestError> {
    let arguments = Value::Object(params.arguments.clone().unwrap_or_default());
    serde_json::from_value(arguments)
        .map_err(|error| RequestError::new(format!("invalid arguments: {error}")))
}

/// `text` as Python's `repr` writes a string: in single quotes, or in
/// double quotes when it holds a single quote and no double quote.
pub(in crate::transforms) fn repr(text: &str) -> String {
    let quote = if text.contains('\'') && !text.contains('"') { '"' } else { '\'' };
    let mut out = String::from(quote);
    for c in text.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            c => out.push(c),
        }
    }
    out.push(quote);
    out
}

/// The error a tool named `tool` answers with when its request of the
/// server failed with `error`.  A component the server does not serve to
/// the caller, which `unknown` recognizes, gets Python's text, `python`,
/// after the tool's name, or the tool's name alone when the server masks
/// error details, as Python masks it.  Another protocol error answers with
/// its message, which a tool call shows as a tool error.
pub(in crate::transforms) fn failed(
    ctx: &Context,
    tool: &str,
    error: RequestError,
    unknown: &ProtocolError,
    python: &str,
) -> RequestError {
    let Some(protocol) = error.as_protocol() else {
        return error;
    };
    if protocol.code() == unknown.code() && protocol.message() == unknown.message() {
        return refused(ctx, tool, python);
    }
    RequestError::new(protocol.message().to_owned())
}

/// A tool error naming `tool` and `detail`, or `tool` alone when the server
/// masks error details, as Python's tools answer an error they raise.
pub(in crate::transforms) fn refused(ctx: &Context, tool: &str, detail: &str) -> RequestError {
    let tool = repr(tool);
    match ctx.mask_error_details() {
        true => RequestError::new(format!("Error calling tool {tool}")),
        false => RequestError::new(format!("Error calling tool {tool}: {detail}")),
    }
}
