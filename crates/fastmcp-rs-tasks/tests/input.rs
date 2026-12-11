//! Tasks that ask for input: `input_required` with the requests, and
//! `tasks/update` with the answers, one round or several.

#![expect(
    clippy::unwrap_used,
    reason = "test helpers fail the test the same way the tests do"
)]

mod harness;

use fastmcp::{
    Context, FastMCP,
    client::Client,
    elicitation::{Elicitation, InputRequired},
    protocol::{ElicitRequest, ElicitRequestParams, ElicitResult, InputRequest},
    tools::{Tool, ToolError},
};
use fastmcp_tasks::TasksExtension;
use harness::{connect_with, request_keys, result_text, settle, start, update};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize, JsonSchema)]
struct Empty {}

#[derive(Deserialize, JsonSchema)]
struct Name {
    name: String,
}

/// A task tool that asks for a name, then for a color in a second round.
fn two_rounds() -> Tool {
    Tool::new("ask", |ctx: Context, _: Empty| async move {
        let Elicitation::Accept(Name { name }) = ctx.elicit::<Name>("name", "Who?")? else {
            return Ok::<_, ToolError>("declined".to_owned());
        };
        let color = ctx.elicit_value::<String>("color", "Color?")?;
        Ok(format!("{name} likes {color:?}"))
    })
    .task(true)
}

/// A form that asks for one string, `field`.
fn ask_for(field: &str) -> InputRequest {
    let schema = json!({ "type": "object", "properties": { field: { "type": "string" } } });
    InputRequest::Elicitation(ElicitRequest::new(
        ElicitRequestParams::FormElicitationParams {
            meta: None,
            message: format!("{field}?"),
            requested_schema: serde_json::from_value(schema).unwrap(),
        },
    ))
}

/// A task tool that asks two questions at once, as the conformance
/// suite's `multi_input` does.
fn both_at_once() -> Tool {
    Tool::new("both", |ctx: Context, _: Empty| async move {
        let first = ctx.input_response::<ElicitResult>("first");
        let second = ctx.input_response::<ElicitResult>("second");
        let (Some(first), Some(second)) = (first, second) else {
            let asked = [
                ("first".to_owned(), ask_for("first")),
                ("second".to_owned(), ask_for("second")),
            ];
            return Err(ToolError::input_required(InputRequired::new(asked)));
        };
        Ok::<_, ToolError>(format!("{:?} {:?}", first.content, second.content))
    })
    .task(true)
}

async fn client(tool: Tool) -> Client {
    let mcp = FastMCP::new("s")
        .tool(tool)
        .extension(TasksExtension::new().name(harness::docket_name()));
    let builder =
        Client::builder().on_elicitation(|_| async { panic!("a task asks through tasks/get") });
    connect_with(builder, &mcp).await
}

fn accept(content: Value) -> Value {
    json!({ "action": "accept", "content": content })
}

#[tokio::test]
async fn a_task_asks_through_tasks_get_and_resumes_with_the_answers() {
    let client = client(two_rounds()).await;
    let id = start(&client, "ask", json!({})).await;

    let first = settle(&client, &id).await;
    let [name_key] = request_keys(&first).try_into().unwrap();
    update(
        &client,
        &id,
        json!({ name_key.clone(): accept(json!({ "name": "Ada" })) }),
    )
    .await
    .unwrap();
    let second = settle(&client, &id).await;
    let [color_key] = request_keys(&second).try_into().unwrap();
    update(
        &client,
        &id,
        json!({ color_key.clone(): accept(json!({ "value": "teal" })) }),
    )
    .await
    .unwrap();
    let done = settle(&client, &id).await;

    assert_eq!(
        (
            &first["status"],
            &first["inputRequests"][&name_key]["method"],
            name_key.starts_with(&format!("{id}:")),
            name_key != color_key,
            result_text(&done)
        ),
        (
            &json!("input_required"),
            &json!("elicitation/create"),
            true,
            true,
            "Ada likes Accept(\"teal\")"
        )
    );
}

#[tokio::test]
async fn a_partial_update_leaves_the_rest_outstanding() {
    let client = client(both_at_once()).await;
    let id = start(&client, "both", json!({})).await;
    let asked = settle(&client, &id).await;
    let key_for = |question: &str| {
        let keys = request_keys(&asked);
        let message = format!("{question}?");
        keys.into_iter()
            .find(|key| asked["inputRequests"][key]["params"]["message"] == message)
            .unwrap()
    };
    let (first, second) = (key_for("first"), key_for("second"));

    update(
        &client,
        &id,
        json!({ first: accept(json!({ "first": "x" })) }),
    )
    .await
    .unwrap();
    let partial = settle(&client, &id).await;
    update(
        &client,
        &id,
        json!({ second.clone(): accept(json!({ "second": "y" })) }),
    )
    .await
    .unwrap();
    let done = settle(&client, &id).await;

    assert_eq!(
        (request_keys(&partial), result_text(&done)),
        (
            vec![second],
            r#"Some(Object {"first": String("x")}) Some(Object {"second": String("y")})"#
        )
    );
}

#[tokio::test]
async fn answers_to_keys_the_task_is_not_waiting_on_are_ignored() {
    let client = client(two_rounds()).await;
    let id = start(&client, "ask", json!({})).await;
    let asked = settle(&client, &id).await;

    update(
        &client,
        &id,
        json!({ "made-up": accept(json!({ "name": "Eve" })) }),
    )
    .await
    .unwrap();
    let after = settle(&client, &id).await;

    assert_eq!(request_keys(&after), request_keys(&asked));
}

#[tokio::test]
async fn an_update_to_a_task_that_is_not_waiting_does_nothing() {
    let tool = Tool::new("quick", |_: Context, _: Empty| async { "quick" }).task(true);
    let client = client(tool).await;
    let id = start(&client, "quick", json!({})).await;
    settle(&client, &id).await;

    update(&client, &id, json!({ "k": accept(json!({})) }))
        .await
        .unwrap();
    let after = settle(&client, &id).await;

    assert_eq!(result_text(&after), "quick");
}

#[tokio::test]
async fn a_cancelled_task_waiting_for_input_is_cancelled() {
    let client = client(two_rounds()).await;
    let id = start(&client, "ask", json!({})).await;
    let asked = settle(&client, &id).await;
    let [key] = request_keys(&asked).try_into().unwrap();

    harness::cancel(&client, &id).await.unwrap();
    update(
        &client,
        &id,
        json!({ key: accept(json!({ "name": "Ada" })) }),
    )
    .await
    .unwrap();
    let after = harness::get(&client, &id).await.unwrap();

    assert_eq!(
        (&after["status"], after.get("inputRequests")),
        (&json!("cancelled"), None)
    );
}
