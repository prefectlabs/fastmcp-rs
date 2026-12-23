//! The endpoints of the authorization server, ported from the MCP SDK's
//! `mcp.server.auth.handlers` and the routes `create_auth_routes` builds
//! for them, with the HTTP behavior of the Starlette app they run in.

mod authorize;
mod cors;
pub(crate) mod form;
mod metadata;
mod register;
mod revoke;
mod token;
mod unknown_client;
mod validation;

use axum::{
    body::Body,
    extract::FromRequest as _,
    http::{HeaderMap, HeaderValue, Method, Request, StatusCode, header},
    response::{IntoResponse, Response},
};

pub(crate) use self::{
    authorize::authorize, metadata::metadata, register::register, revoke::revoke, token::token,
};

/// The largest request body an endpoint reads.  Every endpoint answers
/// requests that carry no credentials, or reads the body to find them, so
/// anyone can make the server hold this much for each connection.  The MCP
/// SDK's `DEFAULT_MAX_REQUEST_BODY_SIZE` is 4 MiB.
///
/// 64 KiB leaves room for all that a client sends: a registration, whose
/// metadata is a few hundred bytes, or a few kilobytes with a key set; a
/// token request, whose largest members are a client assertion and an
/// ID-JAG, each a JWT of a few kilobytes; and the authorization,
/// revocation, and consent forms.
const MAX_BODY: usize = 64 * 1024;

/// Answers with Starlette's 405 when `method` is not one of `allowed`,
/// which a route lists sorted, as Starlette writes its `Allow` header.
pub(crate) fn method_not_allowed(method: &Method, allowed: &[&str]) -> Option<Response> {
    if allowed.contains(&method.as_str()) {
        return None;
    }
    let mut response = plain_text(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed");
    let allow = HeaderValue::from_str(&allowed.join(", ")).ok();
    response
        .headers_mut()
        .extend(allow.map(|allow| (header::ALLOW, allow)));
    Some(response)
}

/// The request's headers and body, or 413 when the body is longer than
/// [`MAX_BODY`] or than the limit of an axum `DefaultBodyLimit` layer, which
/// the `FastMCP` server sets to its `max_request_body_bytes`, or 408 when it
/// took longer to arrive than the server's `request_body_timeout`.
pub(crate) async fn read_body(request: Request<Body>) -> Result<(HeaderMap, Vec<u8>), Response> {
    let (parts, body) = request.into_parts();
    let declared = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok());
    let too_large = || plain_text(StatusCode::PAYLOAD_TOO_LARGE, "Request body too large");
    if declared.is_some_and(|size| size > MAX_BODY as u64) {
        return Err(too_large());
    }
    let headers = parts.headers.clone();
    // The `Bytes` extractor reads the layer's limit from the request, and
    // the body it reads stops at this endpoint's own.
    let body = Body::new(http_body_util::Limited::new(body, MAX_BODY));
    let request = Request::from_parts(parts, body);
    match axum::body::Bytes::from_request(request, &()).await {
        Ok(bytes) => Ok((headers, bytes.to_vec())),
        Err(error) if timed_out(&error) => {
            let late = "Request body took too long to arrive";
            Err(plain_text(StatusCode::REQUEST_TIMEOUT, late))
        }
        Err(_) => Err(too_large()),
    }
}

/// Whether `error` comes from the server's `request_body_timeout`, which
/// fails a read with [`std::io::ErrorKind::TimedOut`].
fn timed_out(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |error| error.source())
        .filter_map(|error| error.downcast_ref::<std::io::Error>())
        .any(|error| error.kind() == std::io::ErrorKind::TimedOut)
}

pub(crate) fn plain_text(status: StatusCode, text: &str) -> Response {
    let content_type = [(header::CONTENT_TYPE, "text/plain; charset=utf-8")];
    (status, content_type, text.to_owned()).into_response()
}

/// A JSON response with `headers`, as the SDK's `PydanticJSONResponse`
/// writes one.
pub(crate) fn json(status: StatusCode, body: String, headers: &[(&str, &str)]) -> Response {
    let mut response = (status, [(header::CONTENT_TYPE, "application/json")], body).into_response();
    let headers = headers.iter().filter_map(|(name, value)| {
        let name = header::HeaderName::from_bytes(name.as_bytes()).ok()?;
        Some((name, HeaderValue::from_str(value).ok()?))
    });
    response.headers_mut().extend(headers);
    response
}

/// The headers RFC 6749 section 5.1 requires on a token response.
pub(crate) const NO_STORE: [(&str, &str); 2] =
    [("cache-control", "no-store"), ("pragma", "no-cache")];

/// An OAuth error body, with the members in the order the SDK's models
/// write them, leaving out the ones that are not set.
#[derive(serde::Serialize)]
struct ErrorBody<'a> {
    error: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_description: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    state: Option<&'a str>,
}

/// `{"error": ..., "error_description": ..., "state": ...}`.
pub(crate) fn error_body_with_state(
    error: &str,
    error_description: Option<&str>,
    state: Option<&str>,
) -> String {
    let body = ErrorBody {
        error,
        error_description,
        state,
    };
    // Strings always serialize.
    serde_json::to_string(&body).unwrap_or_default()
}

/// `{"error": ..., "error_description": ...}`.
pub(crate) fn error_body(error: &str, error_description: Option<&str>) -> String {
    error_body_with_state(error, error_description, None)
}

/// The answer to a request that `error` stopped.
pub(crate) fn failed(route: &str, error: &crate::ProviderError) -> Response {
    if let crate::ProviderError::Unavailable = error {
        return unavailable();
    }
    internal_error(route, error)
}

/// The answer to a client whose metadata document cannot be fetched now,
/// which is logged where the fetch failed.
pub(crate) fn unavailable() -> Response {
    let description = "The client's metadata document cannot be fetched now, try again later";
    let body = error_body("temporarily_unavailable", Some(description));
    let mut response = json(StatusCode::SERVICE_UNAVAILABLE, body, &[]);
    let wait = crate::cimd::FAILURE_TTL.into();
    response.headers_mut().insert(header::RETRY_AFTER, wait);
    response
}

/// The 500 that Starlette sends for an exception, without its text: a
/// provider's failure can name its store or its upstream, which the client
/// must not see.  The error is logged instead, with the endpoint `route`.
pub(crate) fn internal_error(route: &str, error: &dyn std::fmt::Display) -> Response {
    tracing::error!(route, %error, "the OAuth provider failed");
    plain_text(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error")
}
