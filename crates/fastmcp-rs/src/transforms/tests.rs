//! The transforms core: the shared lookup, auth checks under every name,
//! the `Mcp-Param-*` header check, and failures.

use std::borrow::Cow;

use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use rstest::rstest;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

use super::{
    Next, PromptKind, ResourceKind, ServedPrompt, ServedResource, ServedTool, ToolKind,
    Transform, Transformed,
};
use crate::{
    Context, FastMCP, RequestSnapshot,
    auth::{AuthMiddleware, require_scopes, restrict_tag, tests::TableProvider},
    client::Client,
    middleware::RequestError,
    prompts::{Arguments, Prompt},
    protocol::{self, CallToolRequestParams, CallToolResponse, JsonObject},
    providers::{Namespace, Provider},
    resources::{Params, Resource},
    tools::Tool,
    transport::HttpService,
};

/// Renames the tool, prompt, and resource `from` to `to`, and gives every
/// tool `tags`.
#[derive(Clone)]
struct Rename {
    from: &'static str,
    to: &'static str,
    tags: Vec<&'static str>,
}

fn rename(from: &'static str, to: &'static str) -> Rename {
    Rename {
        from,
        to,
        tags: Vec::new(),
    }
}

impl Rename {
    fn tagged(mut self, tags: &[&'static str]) -> Self {
        self.tags = tags.to_vec();
        self
    }

    fn outward(&self, name: &str) -> String {
        if name == self.from { self.to } else { name }.to_owned()
    }

    /// The name below for `name`, or `None` for the old name, which the
    /// rename hides.
    fn inward<'a>(&self, name: &'a str) -> Option<&'a str> {
        match name {
            name if name == self.to => Some(self.from),
            name if name == self.from => None,
            name => Some(name),
        }
    }

    fn tool(&self, mut tool: ServedTool) -> ServedTool {
        let name = self.outward(&tool.definition().name);
        let definition = tool.definition_mut();
        definition.name = Cow::Owned(name);
        if !self.tags.is_empty() {
            let meta = json!({"fastmcp": {"tags": self.tags}});
            definition.meta = Some(serde_json::from_value(meta).unwrap());
        }
        tool
    }
}

impl Transform for Rename {
    async fn list_tools(
        &self,
        tools: Vec<ServedTool>,
        _: &Context,
    ) -> Result<Vec<ServedTool>, RequestError> {
        Ok(tools.into_iter().map(|tool| self.tool(tool)).collect())
    }

    async fn get_tool(
        &self,
        name: &str,
        ctx: &Context,
        next: Next<'_, ToolKind>,
    ) -> Result<Option<ServedTool>, RequestError> {
        let Some(inner) = self.inward(name) else {
            return Ok(None);
        };
        Ok(next.get(inner, ctx).await?.map(|tool| self.tool(tool)))
    }

    async fn list_prompts(
        &self,
        prompts: Vec<ServedPrompt>,
        _: &Context,
    ) -> Result<Vec<ServedPrompt>, RequestError> {
        let renamed = prompts.into_iter().map(|mut prompt| {
            prompt.definition_mut().name = self.outward(&prompt.definition().name);
            prompt
        });
        Ok(renamed.collect())
    }

    async fn get_prompt(
        &self,
        name: &str,
        ctx: &Context,
        next: Next<'_, PromptKind>,
    ) -> Result<Option<ServedPrompt>, RequestError> {
        let Some(inner) = self.inward(name) else {
            return Ok(None);
        };
        let found = next.get(inner, ctx).await?;
        Ok(found.map(|prompt| {
            let name = self.outward(&prompt.definition().name);
            let mut definition = prompt.definition().clone();
            definition.name = name;
            prompt.with_definition(definition)
        }))
    }

    async fn list_resources(
        &self,
        resources: Vec<ServedResource>,
        _: &Context,
    ) -> Result<Vec<ServedResource>, RequestError> {
        let renamed = resources.into_iter().map(|mut resource| {
            resource.definition_mut().uri = self.outward(&resource.definition().uri);
            resource
        });
        Ok(renamed.collect())
    }

    async fn get_resource(
        &self,
        uri: &str,
        ctx: &Context,
        next: Next<'_, ResourceKind>,
    ) -> Result<Option<ServedResource>, RequestError> {
        let Some(inner) = self.inward(uri) else {
            return Ok(None);
        };
        let found = next.get(inner, ctx).await?;
        Ok(found.map(|mut resource| {
            resource.definition_mut().uri = self.outward(&resource.definition().uri);
            resource
        }))
    }
}

#[derive(Deserialize, JsonSchema)]
struct Regional {
    #[schemars(extend("x-mcp-header" = "Region"))]
    region: String,
}

fn deploy() -> Tool {
    Tool::new("deploy", |_: Context, args: Regional| async move {
        format!("to {}", args.region)
    })
}

fn tokens() -> TableProvider {
    TableProvider::default()
        .with("reader", "c", &["read"])
        .with("admin", "c", &["read", "admin"])
}

/// A call of `tool` by the holder of `token`, with `region` in the body
/// and `header` in its `Mcp-Param-Region` header.
fn call(tool: &str, token: &str, region: &str, header: &str) -> Request<Body> {
    let meta = json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientInfo": {"name": "test", "version": "1"},
        "io.modelcontextprotocol/clientCapabilities": {},
    });
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"_meta": meta, "name": tool, "arguments": {"region": region}},
    });
    Request::post("/mcp")
        .header("host", "localhost")
        .header("accept", "application/json, text/event-stream")
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {token}"))
        .header("mcp-protocol-version", "2026-07-28")
        .header("mcp-method", "tools/call")
        .header("mcp-name", tool)
        .header("mcp-param-region", header)
        .body(Body::from(body.to_string()))
        .unwrap()
}

/// The status of the answer, and its error or first text, with the tool's
/// name taken out so that answers about two names compare.
async fn answer(service: HttpService, tool: &str, request: Request<Body>) -> (StatusCode, String) {
    let response = service.oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(Body::new(response.into_body()), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8(body.to_vec()).unwrap();
    let data = text.lines().find_map(|line| line.strip_prefix("data: "));
    let body: Value = serde_json::from_str(data.unwrap_or(&text)).unwrap();
    let message = body["error"]["message"]
        .as_str()
        .or(body["result"]["content"][0]["text"].as_str())
        .unwrap_or_default();
    (status, message.replace(tool, "TOOL"))
}

fn regional(server: FastMCP) -> HttpService {
    server.auth(tokens()).http_service().unwrap()
}

#[rstest]
#[case::renamed_matching("ship", "admin", "eu", (StatusCode::OK, "to eu"))]
#[case::renamed_mismatched(
    "ship",
    "admin",
    "us",
    (StatusCode::BAD_REQUEST, "Mcp-Param-Region header `us` does not match body value `eu`")
)]
#[case::old_name_mismatched("deploy", "admin", "us", (StatusCode::OK, "unknown tool: TOOL"))]
#[case::hidden_mismatched("ship", "reader", "us", (StatusCode::OK, "unknown tool: TOOL"))]
#[case::absent_mismatched("nothing", "admin", "us", (StatusCode::OK, "unknown tool: TOOL"))]
#[tokio::test]
async fn headers_are_checked_against_the_tool_the_client_called(
    #[case] tool: &str,
    #[case] token: &str,
    #[case] header: &str,
    #[case] expected: (StatusCode, &str),
) {
    let server = FastMCP::new("s")
        .tool(deploy().auth(require_scopes(["admin"])))
        .add_transform(rename("deploy", "ship"));
    let service = regional(server);

    let (status, message) = answer(service, tool, call(tool, token, "eu", header)).await;

    assert_eq!((status, message.as_str()), expected);
}

#[rstest]
#[case::own_checks(FastMCP::new("s").tool(deploy().auth(require_scopes(["admin"]))))]
#[case::tag_the_transform_adds(FastMCP::new("s").tool(deploy().auth(restrict_tag("secret", ["admin"]))))]
#[tokio::test]
async fn a_hidden_tool_answers_as_an_unknown_one_under_its_new_name(#[case] server: FastMCP) {
    let server = server.add_transform(rename("deploy", "ship").tagged(&["secret"]));
    let service = regional(server);

    let hidden = answer(service.clone(), "ship", call("ship", "reader", "eu", "us")).await;
    let allowed = answer(service.clone(), "ship", call("ship", "admin", "eu", "eu")).await;
    let absent = answer(service, "nothing", call("nothing", "reader", "eu", "us")).await;

    assert_eq!(
        (hidden, allowed.1),
        (absent, "to eu".to_owned())
    );
}

fn echo(name: &str) -> Tool {
    let reply = name.to_owned();
    Tool::new(name, move |_: Context, _: JsonObject| {
        let reply = reply.clone();
        async move { reply }
    })
}

fn detached(server: &FastMCP) -> Context {
    let snapshot: RequestSnapshot = serde_json::from_value(json!({
        "requestId": 1,
        "method": "tools/call",
        "meta": {},
    }))
    .unwrap();
    Context::detached(&server.handle(), snapshot, (), CancellationToken::new()).unwrap()
}

#[tokio::test]
async fn an_auth_middleware_judges_the_tool_under_its_new_name() {
    let server = FastMCP::new("s")
        .tool(deploy())
        .middleware(AuthMiddleware::new(restrict_tag("secret", ["admin"])))
        .add_transform(rename("deploy", "ship").tagged(&["secret"]));
    let service = regional(server);

    let refused = answer(service.clone(), "ship", call("ship", "reader", "eu", "eu")).await;
    let allowed = answer(service, "ship", call("ship", "admin", "eu", "eu")).await;

    assert_eq!(
        (refused.1, allowed.1),
        (
            "Authorization failed for tool 'TOOL': insufficient scope (required: admin)".to_owned(),
            "to eu".to_owned()
        )
    );
}

#[tokio::test]
async fn the_lookup_maps_a_called_name_to_the_name_below_the_transforms() {
    let server = FastMCP::new("s")
        .tool(echo("deploy"))
        .add_transform(rename("deploy", "ship"))
        .add_transform(Namespace::new("ops"));
    let ctx = detached(&server);
    let handle = server.handle();

    let found = handle.served_tool("ops_ship", &ctx).await.unwrap().unwrap();
    let old = handle.served_tool("ops_deploy", &ctx).await.unwrap();

    assert_eq!(
        (found.key(), found.name_before_transforms(), old.is_none()),
        ("tool:ops_ship@".to_owned(), Some("deploy"), true)
    );
}

#[tokio::test]
async fn a_tool_a_transform_makes_has_no_name_below() {
    let tool = ServedTool::from(echo("extra"));

    assert_eq!(tool.name_before_transforms(), None);
}

#[tokio::test]
async fn an_in_process_call_follows_the_transforms() {
    let server = FastMCP::new("s")
        .tool(echo("deploy"))
        .add_transform(rename("deploy", "ship"));
    let ctx = detached(&server);
    let handle = server.handle();

    let called = handle
        .call_tool(CallToolRequestParams::new("ship"), ctx.clone())
        .await
        .unwrap();
    let old = handle
        .call_tool(CallToolRequestParams::new("deploy"), ctx)
        .await
        .err()
        .unwrap();

    let CallToolResponse::Complete(called) = called else {
        panic!("not complete");
    };
    assert_eq!(
        (called.content[0].as_text().unwrap().text.as_str(), old.to_string()),
        ("deploy", "unknown tool: deploy (-32602)".to_owned())
    );
}

fn panicking() -> Tool {
    Tool::new("boom", |_: Context, _: JsonObject| async {
        panic!("secret detail");
        #[expect(unreachable_code, reason = "the type of the handler's result")]
        ""
    })
}

#[tokio::test]
async fn a_panic_names_the_tool_the_client_called() {
    let server = FastMCP::new("s")
        .tool(panicking())
        .add_transform(rename("boom", "kaboom"));
    let client = Client::connect(&server).await.unwrap();

    let result = client.call_tool_raw("kaboom", json!({})).await.unwrap();
    client.close().await.unwrap();

    assert_eq!(
        result.content[0].as_text().unwrap().text,
        "Error calling tool 'kaboom'"
    );
}

/// A transform that fails or panics on every list and lookup of tools.
struct Broken {
    panics: bool,
}

impl Broken {
    fn fail<T>(&self) -> Result<T, RequestError> {
        assert!(!self.panics, "the transform broke");
        Err(RequestError::new("the transform broke"))
    }
}

impl Transform for Broken {
    async fn list_tools(
        &self,
        _: Vec<ServedTool>,
        _: &Context,
    ) -> Result<Vec<ServedTool>, RequestError> {
        self.fail()
    }

    async fn get_tool(
        &self,
        _: &str,
        _: &Context,
        _: Next<'_, ToolKind>,
    ) -> Result<Option<ServedTool>, RequestError> {
        self.fail()
    }
}

#[rstest]
#[case::error(false, "the transform broke")]
#[case::panic(true, "a transform panicked")]
#[tokio::test]
async fn a_broken_transform_fails_the_request_and_serves_nothing(
    #[case] panics: bool,
    #[case] message: &str,
) {
    let server = FastMCP::new("s")
        .tool(echo("deploy"))
        .add_transform(Broken { panics });
    let client = Client::connect(&server).await.unwrap();

    let listed = client.list_tools().await.unwrap_err().to_string();
    let called = client.call_tool_raw("deploy", json!({})).await;
    client.close().await.unwrap();

    let called = called.unwrap();
    assert_eq!(
        (listed, called.is_error, called.content[0].as_text().unwrap().text.as_str()),
        (format!("{message} (-32603)"), Some(true), message)
    );
}

fn greeting(name: &str) -> Prompt {
    Prompt::new(name, |_: Context, _: Arguments| async { "hello" })
        .argument::<Option<String>>("who", None)
        .complete("who", |_, _| async { vec!["ada".to_owned()] })
}

fn note(uri: &str) -> Resource {
    Resource::new(uri, |_: Context, _: Params| async { "a note" }).unwrap()
}

fn renamed_server() -> FastMCP {
    FastMCP::new("s")
        .prompt(greeting("secret"))
        .prompt(greeting("guarded").auth(require_scopes(["admin"])))
        .resource(note("data://secret"))
        .add_transform(rename("secret", "public"))
        .add_transform(rename("data://secret", "data://public"))
}

#[tokio::test]
async fn prompts_and_resources_are_served_under_their_new_names_only() {
    let client = Client::connect(&renamed_server()).await.unwrap();

    let prompts = client.list_prompts().await.unwrap();
    let resources = client.list_resources().await.unwrap();
    let got = client.get_prompt("public", json!({})).await.unwrap();
    let read = client.read_resource("data://public").await.unwrap();
    let old_prompt = client.get_prompt("secret", json!({})).await.unwrap_err();
    let old_read = client.read_resource("data://secret").await.unwrap_err();
    let hidden = client.get_prompt("guarded", json!({})).await.unwrap_err();
    client.close().await.unwrap();

    let names: Vec<_> = prompts.iter().map(|p| p.name.as_str()).collect();
    let uris: Vec<_> = resources.iter().map(|r| r.uri.as_str()).collect();
    assert_eq!((names, uris), (vec!["public"], vec!["data://public"]));
    assert_eq!(
        (
            got.messages.len(),
            read.contents.len(),
            old_prompt.to_string(),
            old_read.to_string(),
            hidden.to_string()
        ),
        (
            1,
            1,
            "unknown prompt: secret (-32602)".to_owned(),
            "unknown resource: data://secret (-32602)".to_owned(),
            "unknown prompt: guarded (-32602)".to_owned()
        )
    );
}

#[rstest]
#[case::new_name("public", Ok(vec!["ada".to_owned()]))]
#[case::old_name("secret", Err("unknown prompt: secret (-32602)".to_owned()))]
#[case::hidden("guarded", Err("unknown prompt: guarded (-32602)".to_owned()))]
#[tokio::test]
async fn a_completion_names_a_prompt_as_the_transforms_serve_it(
    #[case] name: &str,
    #[case] expected: Result<Vec<String>, String>,
) {
    let client = Client::connect(&renamed_server()).await.unwrap();

    let completed = client
        .complete(protocol::Reference::for_prompt(name), "who", "", Default::default())
        .await;
    client.close().await.unwrap();

    assert_eq!(
        completed.map(|info| info.values).map_err(|e| e.to_string()),
        expected
    );
}

#[tokio::test]
async fn a_completion_of_a_template_follows_its_namespace() {
    let template = Resource::new("files://{id}", |_: Context, _: Params| async { "file" })
        .unwrap()
        .complete("id", |_, _| async { vec!["one".to_owned()] });
    let server = FastMCP::new("s")
        .resource(template)
        .add_transform(Namespace::new("ns"));
    let client = Client::connect(&server).await.unwrap();

    let completed = client
        .complete(protocol::Reference::for_resource("files://ns/{id}"), "id", "", Default::default())
        .await
        .unwrap();
    let outside = client
        .complete(protocol::Reference::for_resource("files://{id}"), "id", "", Default::default())
        .await
        .unwrap_err();
    client.close().await.unwrap();

    assert_eq!(
        (completed.values, outside.to_string()),
        (
            vec!["one".to_owned()],
            "unknown resource template: files://{id} (-32602)".to_owned()
        )
    );
}

#[tokio::test]
async fn an_auth_middleware_hides_a_renamed_prompt_from_a_completion() {
    let server = renamed_server().middleware(AuthMiddleware::new(require_scopes(["admin"])));
    let client = Client::connect(&server).await.unwrap();

    let completed = client
        .complete(protocol::Reference::for_prompt("public"), "who", "", Default::default())
        .await
        .unwrap_err();
    client.close().await.unwrap();

    assert_eq!(completed.to_string(), "unknown prompt: public (-32602)");
}

/// A provider that serves one tool, `listed`.
struct Listed;

impl Provider for Listed {
    async fn list_tools(&self, _: &Context) -> Result<Vec<protocol::Tool>, RequestError> {
        Ok(vec![echo("listed").definition().clone()])
    }

    async fn call_tool(
        &self,
        params: CallToolRequestParams,
        _: Context,
    ) -> Result<Option<CallToolResponse>, RequestError> {
        let result = protocol::CallToolResult::success(vec![protocol::ContentBlock::text(
            format!("provided {}", params.name),
        )]);
        Ok((params.name == "listed").then_some(CallToolResponse::Complete(result)))
    }
}

#[tokio::test]
async fn a_providers_own_transforms_apply_before_its_namespace() {
    let provider = Transformed::new(Listed).with(rename("listed", "shown"));
    let server = FastMCP::new("s").add_provider(provider, Some("p"));
    let client = Client::connect(&server).await.unwrap();

    let names: Vec<_> = (client.list_tools().await.unwrap().iter())
        .map(|tool| tool.name.to_string())
        .collect();
    let called = client.call_tool_raw("p_shown", json!({})).await.unwrap();
    let old = client.call_tool_raw("p_listed", json!({})).await.unwrap_err();
    client.close().await.unwrap();

    assert_eq!(
        (names, called.content[0].as_text().unwrap().text.as_str(), old.to_string()),
        (
            vec!["p_shown".to_owned()],
            "provided listed",
            "unknown tool: p_listed (-32602)".to_owned()
        )
    );
}

/// A provider of one of each kind of component: the tool `t`, the resource
/// `data://r`, the template `data://t/{id}`, and the prompt `p`.
struct Each;

fn contents(uri: &str) -> protocol::ReadResourceResponse {
    let text = protocol::ResourceContents::text(format!("read {uri}"), uri);
    protocol::ReadResourceResponse::Complete(protocol::ReadResourceResult::new(vec![text]))
}

impl Provider for Each {
    async fn list_tools(&self, _: &Context) -> Result<Vec<protocol::Tool>, RequestError> {
        Ok(vec![echo("t").definition().clone()])
    }

    async fn list_resources(&self, _: &Context) -> Result<Vec<protocol::Resource>, RequestError> {
        Ok(vec![protocol::Resource::new("data://r", "r")])
    }

    async fn list_resource_templates(
        &self,
        _: &Context,
    ) -> Result<Vec<protocol::ResourceTemplate>, RequestError> {
        let template = protocol::ResourceTemplate::new("data://t/{id}", "t");
        Ok(vec![template])
    }

    async fn read_resource(
        &self,
        params: protocol::ReadResourceRequestParams,
        _: Context,
    ) -> Result<Option<protocol::ReadResourceResponse>, RequestError> {
        Ok(Some(contents(&params.uri)))
    }

    async fn list_prompts(&self, _: &Context) -> Result<Vec<protocol::Prompt>, RequestError> {
        Ok(vec![protocol::Prompt::new("p", None::<String>, None)])
    }

    async fn render_prompt(
        &self,
        params: protocol::GetPromptRequestParams,
        _: Context,
    ) -> Result<Option<protocol::GetPromptResponse>, RequestError> {
        let message = protocol::PromptMessage::new_text(
            protocol::Role::User,
            format!("prompt {}", params.name),
        );
        let result = protocol::GetPromptResult::new(vec![message]);
        Ok(Some(protocol::GetPromptResponse::Complete(result)))
    }
}

#[tokio::test]
async fn a_providers_transforms_cover_every_kind_of_component() {
    let provider = Transformed::new(Each).with(Namespace::new("v"));
    let described = format!("{provider:?}");
    let server = FastMCP::new("s").add_provider(provider, None);
    let client = Client::connect(&server).await.unwrap();

    let resources = client.list_resources().await.unwrap();
    let templates = client.list_resource_templates().await.unwrap();
    let prompts = client.list_prompts().await.unwrap();
    let fixed = client.read_resource("data://v/r").await.unwrap();
    let templated = client.read_resource("data://v/t/7").await.unwrap();
    let outside = client.read_resource("data://t/7").await.unwrap_err();
    let prompt = client.get_prompt("v_p", json!({})).await.unwrap();
    let old_prompt = client.get_prompt("p", json!({})).await.unwrap_err();
    client.close().await.unwrap();

    let text = |result: &protocol::ReadResourceResult| match &result.contents[0] {
        protocol::ResourceContents::TextResourceContents { uri, text, .. } => {
            (uri.clone(), text.clone())
        }
        other => panic!("not text: {other:?}"),
    };
    assert!(described.contains("Namespace"), "{described}");
    assert_eq!(
        (
            resources[0].uri.as_str(),
            templates[0].uri_template.as_str(),
            prompts[0].name.as_str(),
        ),
        ("data://v/r", "data://v/t/{id}", "v_p")
    );
    assert_eq!(
        (text(&fixed), text(&templated), outside.to_string()),
        (
            ("data://v/r".to_owned(), "read data://r".to_owned()),
            ("data://v/t/7".to_owned(), "read data://t/7".to_owned()),
            "unknown resource: data://t/7 (-32602)".to_owned()
        )
    );
    assert_eq!(
        (prompt.messages[0].content.as_text().unwrap().text.as_str(), old_prompt.to_string()),
        (
            "prompt p",
            "unknown prompt: p (-32602)".to_owned()
        )
    );
}
