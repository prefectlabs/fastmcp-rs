//! How long the server waits for a client to send a request.
//!
//! axum serves connections with no limit on how long a request's headers
//! may take, so a client that sends part of them holds the connection, and
//! what was read of them, for as long as it likes. hyper has a limit, but
//! axum does not offer it, and it also runs on a connection that is only
//! idle, which would cut the ones that a load balancer keeps for later.
//! The stream sees when bytes arrive, and the service tells it when a
//! request has its headers and when its response has gone, so the limit is
//! kept here.

use std::{
    io,
    net::IpAddr,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use axum::{
    body::{Body, HttpBody},
    response::Response,
};
use futures::{StreamExt, stream};
use http_body_util::BodyExt;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    time::{Instant, Sleep},
};

/// How long the headers of a request may take to arrive: from the start of
/// the connection for the first request, and from their first byte for a
/// later one.
const HEADERS: Duration = Duration::from_secs(10);

/// How long a connection may stay open between requests. Load balancers
/// expect a server to keep an idle connection longer than they do, which
/// is up to ten minutes.
const IDLE: Duration = Duration::from_secs(620);

/// Why a request whose body is late fails.
pub(super) const LATE_BODY: &str = "Request body took too long to arrive";

/// The requests of one connection, counted by the service that answers
/// them and read by the connection's [`Patient`] stream.
#[derive(Clone, Debug, Default)]
pub(super) struct Requests(Arc<Counts>);

#[derive(Debug, Default)]
struct Counts {
    begun: AtomicUsize,
    ended: AtomicUsize,
}

impl Requests {
    /// Counts a request whose headers have arrived, until the guard drops.
    pub(super) fn begin(&self) -> Serving {
        self.0.begun.fetch_add(1, Ordering::SeqCst);
        Serving(self.clone())
    }

    fn begun(&self) -> usize {
        self.0.begun.load(Ordering::SeqCst)
    }

    /// Whether a request has begun and its response has not ended.
    fn busy(&self) -> bool {
        self.0.ended.load(Ordering::SeqCst) != self.begun()
    }
}

/// A request that is being answered.
#[derive(Debug)]
pub(super) struct Serving(Requests);

impl Drop for Serving {
    fn drop(&mut self) {
        self.0.0.ended.fetch_add(1, Ordering::SeqCst);
    }
}

impl Serving {
    /// `response`, which counts as being answered until its body has gone.
    pub(super) fn until_sent(self, response: Response) -> Response {
        // Of the ways to keep a value with a body, this one passes on the
        // body's length, which becomes the Content-Length.
        response.map(|body| Body::new(body.map_err(move |error| self.pass(error))))
    }

    #[expect(clippy::unused_self, reason = "the caller holds the guard to call it")]
    fn pass(&self, error: axum::Error) -> axum::Error {
        error
    }
}

/// What the handlers learn of the connection a request arrived on.
#[derive(Clone, Debug)]
pub(super) struct Connection {
    pub(super) local: Option<IpAddr>,
    pub(super) requests: Requests,
}

/// What a connection with no request in progress is waiting for.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Wait {
    /// The rest of a request's headers.
    Headers,
    /// Another request.
    Idle,
}

/// A connection whose reads fail once a client takes too long to send a
/// request's headers. It never fails while a request is being answered,
/// however long that takes.
pub(super) struct Patient<S> {
    stream: S,
    requests: Requests,
    /// The requests that had begun when `wait` was set.
    seen: usize,
    wait: Option<Wait>,
    late: Pin<Box<Sleep>>,
}

impl<S> Patient<S> {
    /// Waits for the first request on `stream`.
    pub(super) fn new(stream: S) -> Self {
        Self {
            stream,
            requests: Requests::default(),
            seen: 0,
            wait: Some(Wait::Headers),
            late: Box::pin(tokio::time::sleep(HEADERS)),
        }
    }

    pub(super) fn stream(&self) -> &S {
        &self.stream
    }

    pub(super) fn requests(&self) -> Requests {
        self.requests.clone()
    }

    fn wait(&mut self, wait: Wait, limit: Duration) {
        self.wait = Some(wait);
        self.late.as_mut().reset(Instant::now() + limit);
    }

    /// Bytes have arrived, which begin a request unless one is in progress.
    fn arrived(&mut self) {
        if self.wait != Some(Wait::Headers) && !self.requests.busy() {
            self.wait(Wait::Headers, HEADERS);
        }
    }

    /// Nothing has arrived. Fails when the client is late, and wakes the
    /// task when it will be.
    fn overdue(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.requests.busy() {
            return Poll::Pending;
        }
        if self.wait.is_none() {
            self.wait(Wait::Idle, IDLE);
        }
        let late = self.late.as_mut().poll(cx);
        late.map(|()| Err(io::ErrorKind::TimedOut.into()))
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Patient<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        // A request has begun since the last read, so that wait is over.
        let begun = self.requests.begun();
        if begun != self.seen {
            self.seen = begun;
            self.wait = None;
        }
        let read = Pin::new(&mut self.stream).poll_read(cx, buf);
        if read.is_pending() {
            return self.overdue(cx);
        }
        self.arrived();
        read
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Patient<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        // A client that still reads the last response is not idle.
        self.wait.take_if(|wait| *wait == Wait::Idle);
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

/// `body`, whose reads fail with [`io::ErrorKind::TimedOut`] when it has
/// not all arrived within `limit`.
pub(super) fn timely(body: Body, limit: Duration) -> Body {
    if body.is_end_stream() {
        return body;
    }
    let mut data = body.into_data_stream();
    let mut late = Box::pin(tokio::time::sleep(limit));
    Body::from_stream(stream::poll_fn(move |cx| {
        let read = data.poll_next_unpin(cx);
        if read.is_pending() {
            let late = late.as_mut().poll(cx);
            return late.map(|()| {
                let late = io::Error::new(io::ErrorKind::TimedOut, LATE_BODY);
                Some(Err(axum::Error::new(late)))
            });
        }
        read
    }))
}

#[cfg(test)]
mod tests {
    use axum::response::IntoResponse;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex},
        time::timeout,
    };

    use super::*;

    const HOUR: Duration = Duration::from_secs(3600);

    /// The two ends of a new connection, the server's end first.
    fn connection() -> (Patient<DuplexStream>, DuplexStream) {
        let (server, client) = duplex(64);
        (Patient::new(server), client)
    }

    /// How long the server reads before it gives up on the client.
    async fn patience(server: &mut Patient<DuplexStream>) -> Duration {
        let start = Instant::now();
        let error = server.read_to_end(&mut Vec::new()).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        start.elapsed()
    }

    /// Reads the request that `client` sends, and leaves it in progress.
    async fn request(server: &mut Patient<DuplexStream>, client: &mut DuplexStream) -> Serving {
        client.write_all(b"GET").await.unwrap();
        server.read_exact(&mut [0; 3]).await.unwrap();
        server.requests().begin()
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_requests_headers_are_timed_from_the_start_of_the_connection() {
        let (mut server, mut client) = connection();
        let sending = async {
            loop {
                tokio::time::sleep(Duration::from_secs(3)).await;
                client.write_all(b"x").await.unwrap();
            }
        };

        // Sending a little at a time wins no more time.
        let waited = tokio::select! {
            waited = patience(&mut server) => waited,
            () = sending => unreachable!(),
        };

        assert_eq!(waited, HEADERS);
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_in_progress_is_never_cut_off() {
        let (mut server, mut client) = connection();
        let serving = request(&mut server, &mut client).await;
        client.write_all(b"body").await.unwrap();

        let read = timeout(HOUR, server.read_to_end(&mut Vec::new())).await;

        assert!(read.is_err());
        drop(serving);
    }

    #[tokio::test(start_paused = true)]
    async fn an_idle_connection_outlasts_a_load_balancers() {
        let (mut server, mut client) = connection();
        drop(request(&mut server, &mut client).await);

        assert_eq!(patience(&mut server).await, IDLE);
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_still_taking_the_last_response_is_not_idle() {
        let (mut server, mut client) = connection();
        drop(request(&mut server, &mut client).await);
        let minute = Duration::from_secs(60);
        assert!(timeout(minute, server.read_u8()).await.is_err());

        server.write_all(b"HTTP").await.unwrap();
        server.flush().await.unwrap();

        assert_eq!(patience(&mut server).await, IDLE);
    }

    #[tokio::test(start_paused = true)]
    async fn a_later_requests_headers_are_timed_from_their_first_byte() {
        let (mut server, mut client) = connection();
        drop(request(&mut server, &mut client).await);
        let minute = Duration::from_secs(60);
        assert!(timeout(minute, server.read_u8()).await.is_err());

        client.write_all(b"G").await.unwrap();

        assert_eq!(patience(&mut server).await, HEADERS);
    }

    #[tokio::test]
    async fn closing_the_stream_closes_the_connection() {
        let (mut server, mut client) = connection();

        server.shutdown().await.unwrap();

        assert_eq!(client.read_to_end(&mut Vec::new()).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn a_request_is_in_progress_until_its_response_has_gone() {
        let requests = Requests::default();
        let failed = Err::<&str, _>(io::Error::other("cut"));
        let body = Body::from_stream(stream::iter([Ok("part"), failed]));

        let response = requests.begin().until_sent(body.into_response());
        let mut body = response.into_body().into_data_stream();
        assert_eq!(body.next().await.unwrap().unwrap(), "part");
        assert_eq!(body.next().await.unwrap().unwrap_err().to_string(), "cut");
        let during = requests.busy();
        drop(body);

        assert_eq!((during, requests.busy()), (true, false));
    }

    #[tokio::test]
    async fn a_response_keeps_its_length() {
        let response = Requests::default()
            .begin()
            .until_sent("four".into_response());

        assert_eq!(response.body().size_hint().exact(), Some(4));
    }
}
