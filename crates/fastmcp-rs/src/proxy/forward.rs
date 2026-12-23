use super::{Result, wire::Progress};
use crate::{
    Context, ProtocolError,
    client::{Client, ClientError},
    elicitation::{self, InputRequired},
    middleware::RequestError,
    protocol as p,
};
use rmcp::service::{PeerRequestOptions, ServiceError};
use std::sync::Arc;

pub(super) fn failed() -> RequestError {
    std::io::Error::other("Backend request failed").into()
}

// Protocol metadata identifies a single hop. The backend peer stamps its own
// identity and progress token. Only advertise input the caller can answer.
fn strip(meta: &mut p::JsonObject) {
    for key in [
        "io.modelcontextprotocol/protocolVersion",
        "io.modelcontextprotocol/clientInfo",
        "io.modelcontextprotocol/serverInfo",
        "io.modelcontextprotocol/clientCapabilities",
        "progressToken",
    ] {
        meta.remove(key);
    }
}

pub(super) fn clean(meta: &mut Option<p::MetaObject>) {
    if let Some(data) = meta {
        strip(data);
        if data.is_empty() {
            *meta = None;
        }
    }
}

pub(super) fn metadata(ctx: &Context) -> p::RequestMetaObject {
    let mut meta = ctx.meta().clone();
    strip(&mut meta);
    let mut caps = ctx.client_capabilities();
    caps.extensions = None;
    caps.experimental = None;
    caps.extra.clear();
    meta.set_client_capabilities(caps);
    meta
}

/// Why a request to the backend failed.
#[derive(Debug)]
pub(super) struct Failure {
    pub(super) error: RequestError,
    /// The backend cannot have read the request, so sending it again does
    /// not repeat it.
    pub(super) never_arrived: bool,
    /// The connection to the backend ended before the answer.
    pub(super) disconnected: bool,
    /// Keeps the connection busy until the failure is dealt with, so that
    /// no other request takes the exit that this one died with for an idle
    /// one.
    #[expect(dead_code, reason = "held, not read")]
    pub(super) request: Option<Arc<Progress>>,
}

impl From<RequestError> for Failure {
    fn from(error: RequestError) -> Self {
        Self {
            error,
            never_arrived: false,
            disconnected: false,
            request: None,
        }
    }
}

impl From<Failure> for RequestError {
    fn from(failure: Failure) -> Self {
        failure.error
    }
}

pub(super) async fn send(
    client: &Client,
    ctx: &Context,
    mut request: p::ClientRequest,
) -> std::result::Result<p::ServerResult, Failure> {
    let tool = matches!(request, p::ClientRequest::CallToolRequest(_));
    let options = PeerRequestOptions::no_options().with_meta(metadata(ctx));
    let progress = client.connection().handlers.relay.follow(&mut request);
    let mut events = client.connection().handlers.relay.listen();
    let mut disconnected = false;
    let exchange = async {
        let mut handle = client
            .peer()
            .send_cancellable_request(request, options)
            .await?;
        tokio::select! {
            biased;
            () = ctx.cancelled() => {
                let grace = std::time::Duration::from_millis(100);
                let _ = tokio::time::timeout(grace, handle.cancel(None)).await;
                Err(ServiceError::TransportClosed)
            }
            () = events.relay(ctx, &handle.progress_token) => handle.await_response().await,
            result = &mut handle.rx => result.map_err(|_|ServiceError::TransportClosed)?,
        }
    };
    let response = client.connection().request(async {
        let result = exchange.await;
        // Another failure, such as a response over the size limit, leaves
        // the connection open.
        disconnected = matches!(
            result,
            Err(ServiceError::TransportClosed | ServiceError::TransportSend(_))
        );
        result
    });
    let response = response.await;
    if matches!(response, Ok(_) | Err(ClientError::Protocol(_))) {
        events.answered();
    }
    match response {
        Ok(result) => Ok(result),
        Err(ClientError::Protocol(error)) => Err(refused(ctx, tool, error).into()),
        Err(_) => Err(Failure {
            error: failed(),
            never_arrived: !ctx.is_cancelled() && progress.never_arrived().await,
            disconnected: disconnected && !ctx.is_cancelled(),
            request: Some(progress),
        }),
    }
}

/// The error for a request that the backend answered with `error`.
fn refused(ctx: &Context, tool: bool, error: ProtocolError) -> RequestError {
    if tool && error.code() != -32021 {
        let message = format!(
            "Error calling tool '{}': {}",
            ctx.component(),
            error.message()
        );
        std::io::Error::other(message).into()
    } else if !ctx.mask_error_details() || error.code() == -32021 {
        RequestError::protocol(error)
    } else {
        failed()
    }
}

// The backend owns its opaque state. Wrapping it in the front's sealed
// envelope binds it to the public name, principal and arguments.
pub(super) fn open(ctx: &Context) -> Result<Option<String>> {
    elicitation::begin_round(ctx)?;
    Ok(ctx.request_state::<String>())
}

fn seal(ctx: &Context, mut input: p::InputRequiredResult) -> Result<p::InputRequiredResult> {
    elicitation::set_backend_state(ctx, input.request_state);
    let mut wrapped = elicitation::end_round(
        ctx,
        InputRequired::new(input.input_requests.unwrap_or_default()),
    )?;
    clean(&mut input.meta);
    wrapped.meta = input.meta;
    Ok(wrapped)
}

pub(super) fn call(ctx: &Context, response: p::ServerResult) -> Result<p::CallToolResponse> {
    match response {
        p::ServerResult::CallToolResult(mut result) => {
            if result.is_error == Some(true) && ctx.mask_error_details() {
                return Err(failed());
            }
            clean(&mut result.meta);
            Ok(p::CallToolResponse::Complete(result))
        }
        p::ServerResult::InputRequiredResult(input) => {
            Ok(p::CallToolResponse::InputRequired(seal(ctx, input)?))
        }
        _ => Err(failed()),
    }
}

pub(super) fn read(ctx: &Context, response: p::ServerResult) -> Result<p::ReadResourceResponse> {
    match response {
        p::ServerResult::ReadResourceResult(mut result) => {
            clean(&mut result.meta);
            Ok(p::ReadResourceResponse::Complete(result))
        }
        p::ServerResult::InputRequiredResult(input) => {
            Ok(p::ReadResourceResponse::InputRequired(seal(ctx, input)?))
        }
        _ => Err(failed()),
    }
}

pub(super) fn render(ctx: &Context, response: p::ServerResult) -> Result<p::GetPromptResponse> {
    match response {
        p::ServerResult::GetPromptResult(mut result) => {
            clean(&mut result.meta);
            Ok(p::GetPromptResponse::Complete(result))
        }
        p::ServerResult::InputRequiredResult(input) => {
            Ok(p::GetPromptResponse::InputRequired(seal(ctx, input)?))
        }
        _ => Err(failed()),
    }
}
