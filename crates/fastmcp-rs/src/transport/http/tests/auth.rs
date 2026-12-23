//! The provider routes that the HTTP server serves beside the endpoint,
//! and the Host and Origin checks they get.

use axum::{
    body::Body,
    http::{HeaderValue, Method, Request, StatusCode, header},
};
use rstest::rstest;
use tower::ServiceExt;

use super::{checks, server};
use crate::{
    auth::tests::TableProvider,
    transport::HttpConfig,
    transport::http::{
        Routes, endpoint,
        guard::{Guard, Mode},
    },
};

fn provider() -> TableProvider {
    TableProvider::default()
        .route("/.well-known/oauth-protected-resource/mcp", true)
        .route("/token", false)
}

fn request(method: Method, path: &str, host: &str, origin: Option<&str>) -> Request<Body> {
    let builder = Request::builder()
        .method(method)
        .uri(path)
        .header("host", host);
    let builder = match origin {
        Some(origin) => builder.header("origin", origin),
        None => builder,
    };
    builder.body(Body::empty()).unwrap()
}

/// The status a server with [`provider`] and `guard` answers `request` with.
async fn status(guard: Option<Guard>, request: Request<Body>) -> StatusCode {
    let server = server().auth(provider());
    let service = server.http_service().unwrap();
    let routes = Routes::new(&server, &HttpConfig::default(), guard).unwrap();
    endpoint(service, "/mcp".into(), routes, request)
        .await
        .status()
}

const METADATA: &str = "/.well-known/oauth-protected-resource/mcp";
const APP: Option<&str> = Some("https://app.example.com");

#[rstest]
#[case::metadata(Method::GET, METADATA, None, StatusCode::OK)]
#[case::private_route(Method::GET, "/token", None, StatusCode::OK)]
#[case::another_path(Method::GET, "/other", None, StatusCode::NOT_FOUND)]
#[case::the_endpoint_needs_a_token(Method::POST, "/mcp", None, StatusCode::UNAUTHORIZED)]
#[tokio::test]
async fn the_server_serves_the_provider_routes_beside_the_endpoint(
    #[case] method: Method,
    #[case] path: &str,
    #[case] origin: Option<&str>,
    #[case] expected: StatusCode,
) {
    let request = request(method, path, "api.example.com", origin);

    assert_eq!(status(None, request).await, expected);
}

// On a non-loopback bind with no settings, only reading a public route is
// open to a page on another origin.
#[rstest]
#[case::read_metadata(Method::GET, METADATA, StatusCode::OK)]
#[case::head_metadata(Method::HEAD, METADATA, StatusCode::OK)]
#[case::preflight_metadata(Method::OPTIONS, METADATA, StatusCode::METHOD_NOT_ALLOWED)]
#[case::post_to_metadata(Method::POST, METADATA, StatusCode::FORBIDDEN)]
#[case::read_private_route(Method::GET, "/token", StatusCode::FORBIDDEN)]
#[case::post_to_private_route(Method::POST, "/token", StatusCode::FORBIDDEN)]
#[tokio::test]
async fn only_reading_a_public_route_skips_the_spec_origin_check(
    #[case] method: Method,
    #[case] path: &str,
    #[case] expected: StatusCode,
) {
    let request = request(method, path, "api.example.com", APP);

    assert_eq!(status(Some(public_bind()), request).await, expected);
}

fn public_bind() -> Guard {
    checks(Mode::OriginOnly, "0.0.0.0")
}

fn loopback_bind() -> Guard {
    checks(Mode::Auto, "127.0.0.1")
}

#[rstest]
#[case::same_origin_private_route(
    public_bind(),
    Method::POST,
    "/token",
    "api.example.com",
    Some("https://api.example.com"),
    StatusCode::METHOD_NOT_ALLOWED
)]
#[case::other_host_metadata(
    loopback_bind(),
    Method::GET,
    METADATA,
    "evil.example",
    None,
    StatusCode::MISDIRECTED_REQUEST
)]
#[case::other_origin_metadata(
    loopback_bind(),
    Method::GET,
    METADATA,
    "localhost",
    APP,
    StatusCode::FORBIDDEN
)]
#[case::loopback_metadata(
    loopback_bind(),
    Method::GET,
    METADATA,
    "localhost",
    None,
    StatusCode::OK
)]
#[tokio::test]
async fn the_routes_keep_pythons_checks(
    #[case] guard: Guard,
    #[case] method: Method,
    #[case] path: &str,
    #[case] host: &str,
    #[case] origin: Option<&str>,
    #[case] expected: StatusCode,
) {
    assert_eq!(
        status(Some(guard), request(method, path, host, origin)).await,
        expected
    );
}

/// The status an application that merges the routes from
/// `auth_routes(config)` answers `request` with.
async fn embedded(config: &HttpConfig, request: Request<Body>) -> StatusCode {
    let app = server().auth(provider()).auth_routes(config).unwrap();
    app.oneshot(request).await.unwrap().status()
}

// An application that mounts the endpoint itself gets the same checks on
// the provider routes as on the endpoint, so a route with side effects is
// closed to DNS rebinding and to pages on other origins.
#[rstest]
#[case::rebound_post_on_loopback(
    HttpConfig::default(),
    Method::POST,
    "/token",
    "evil.example",
    Some("https://evil.example"),
    StatusCode::MISDIRECTED_REQUEST
)]
#[case::cross_origin_post(
    HttpConfig::default().host("0.0.0.0"),
    Method::POST,
    "/token",
    "api.example.com",
    APP,
    StatusCode::FORBIDDEN
)]
#[case::cross_origin_read_of_a_private_route(
    HttpConfig::default().host("0.0.0.0"),
    Method::GET,
    "/token",
    "api.example.com",
    APP,
    StatusCode::FORBIDDEN
)]
#[case::cross_origin_read_of_metadata(
    HttpConfig::default().host("0.0.0.0"),
    Method::GET,
    METADATA,
    "api.example.com",
    APP,
    StatusCode::OK
)]
#[case::same_origin_read(
    HttpConfig::default(),
    Method::GET,
    "/token",
    "localhost",
    None,
    StatusCode::OK
)]
#[case::checks_off(
    HttpConfig::default().host_origin_protection(false),
    Method::GET,
    "/token",
    "evil.example",
    Some("https://evil.example"),
    StatusCode::OK
)]
#[tokio::test]
async fn embedded_auth_routes_get_the_endpoints_checks(
    #[case] config: HttpConfig,
    #[case] method: Method,
    #[case] path: &str,
    #[case] host: &str,
    #[case] origin: Option<&str>,
    #[case] expected: StatusCode,
) {
    assert_eq!(
        embedded(&config, request(method, path, host, origin)).await,
        expected
    );
}

// The token comes first whatever the method, so a client that opens with a
// GET learns from the challenge where to get one.
#[rstest]
#[tokio::test]
async fn the_endpoint_checks_the_token_before_the_method(
    #[values(
        Method::GET,
        Method::HEAD,
        Method::PUT,
        Method::PATCH,
        Method::OPTIONS,
        Method::DELETE
    )]
    method: Method,
    #[values(
        (None, StatusCode::UNAUTHORIZED, None, Some("Bearer scope=\"read\"")),
        (Some("Bearer stale"), StatusCode::UNAUTHORIZED, None, Some("Bearer error=\"invalid_token\"")),
        (Some("Bearer narrow"), StatusCode::FORBIDDEN, None, Some("Bearer error=\"insufficient_scope\"")),
        (Some("Bearer good"), StatusCode::METHOD_NOT_ALLOWED, Some("POST"), None),
    )]
    case: (Option<&'static str>, StatusCode, Option<&str>, Option<&str>),
) {
    let (token, status, allow, challenge) = case;
    let provider = provider()
        .with("good", "app", &["read"])
        .with("narrow", "app", &[])
        .requiring(&["read"]);
    let service = server().auth(provider).http_service().unwrap();
    let mut request = request(method, "/mcp", "localhost", None);
    let token = token.map(|token| (header::AUTHORIZATION, HeaderValue::from_static(token)));
    request.headers_mut().extend(token);

    let response = service.oneshot(request).await.unwrap();

    let sent = |name| response.headers().get(name).map(|v| v.to_str().unwrap());
    let challenged = sent(header::WWW_AUTHENTICATE);
    assert_eq!((response.status(), sent(header::ALLOW)), (status, allow));
    assert_eq!(challenged.is_some(), challenge.is_some());
    assert!(
        challenged
            .unwrap_or_default()
            .starts_with(challenge.unwrap_or_default()),
        "{challenged:?}"
    );
}
