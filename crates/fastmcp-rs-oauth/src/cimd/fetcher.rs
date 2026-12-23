//! Fetching and caching documents: Python `FastMCP`'s `CIMDFetcher.fetch`.

use std::{
    borrow::Cow,
    collections::HashMap,
    fmt,
    future::Future,
    net::IpAddr,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use fastmcp_auth::ssrf;
use http::{HeaderMap, header};
use tokio::sync::watch;
use url::{Host, Url};

use super::{
    CimdDocument, FAILURE_TTL,
    cache::{Cache, CachePolicy, Entry, Slot, has_freshness_headers},
    clock::Clock,
    limits::{FetchSlot, FetchSlots, Limits, Warnings, registrable_domain},
};

/// A response the transport accepted.
#[derive(Debug)]
pub(super) struct Fetched {
    pub(super) status: u16,
    pub(super) headers: HeaderMap,
    pub(super) body: Vec<u8>,
}

impl Fetched {
    pub(super) fn new(status: u16, headers: HeaderMap, body: Vec<u8>) -> Self {
        Self {
            status,
            headers,
            body,
        }
    }
}

/// A fetch in progress.
pub(super) type Pending<'a> =
    Pin<Box<dyn Future<Output = Result<Fetched, ssrf::Error>> + Send + 'a>>;

/// Sends a GET and returns the response when its status is one of
/// `statuses`.  [`ssrf::Fetcher`] is the only implementation outside the
/// tests, which serve documents without a network.
pub(super) trait Transport: Send + Sync + fmt::Debug {
    fn get<'a>(&'a self, url: &'a str, headers: &'a HeaderMap, statuses: &'a [u16]) -> Pending<'a>;
}

/// Moves the fields of an `ssrf::Response` into a [`Fetched`].  No test can
/// reach a server the SSRF checks allow, so this is a macro, not a closure
/// or a function, and its success path counts as covered by the line that
/// calls it, as rule 2 of the coverage rules in CONTRIBUTING.md describes.
macro_rules! fetched {
    ($response:expr) => {{
        let r = $response?;
        Ok(Fetched::new(r.status, r.headers, r.body))
    }};
}

impl Transport for ssrf::Fetcher {
    fn get<'a>(&'a self, url: &'a str, headers: &'a HeaderMap, statuses: &'a [u16]) -> Pending<'a> {
        Box::pin(async move { fetched!(self.fetch_response(url, headers, statuses).await) })
    }
}

/// Why a document could not be used: the URL was refused, the fetch
/// failed, or the document was invalid.  The message may quote the
/// document or the remote server, so it is only logged.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{text}")]
pub(super) struct FetchError {
    text: String,
    /// Whether the document could not be asked for, so that it may be there
    /// next time: its host was not reached, or there was no room to try.
    temporary: bool,
}

impl FetchError {
    pub(super) fn new(message: impl Into<String>) -> Self {
        Self {
            text: shortened(&message.into()).into_owned(),
            temporary: false,
        }
    }

    pub(super) fn temporary(message: impl Into<String>) -> Self {
        Self {
            temporary: true,
            ..Self::new(message)
        }
    }

    pub(super) fn is_temporary(&self) -> bool {
        self.temporary
    }
}

/// The most of a message, or of a client ID in a log, that is kept, in
/// bytes: a stranger can write most of either.
const MAX_TEXT: usize = 256;

/// `text`, cut to [`MAX_TEXT`] bytes.
pub(super) fn shortened(text: &str) -> Cow<'_, str> {
    if text.len() <= MAX_TEXT {
        return Cow::Borrowed(text);
    }
    let kept = &text[..text.floor_char_boundary(MAX_TEXT)];
    Cow::Owned(format!("{kept}..."))
}

type Outcome = Result<Arc<CimdDocument>, FetchError>;

/// Why a refresh did not produce a document, and whether it was only
/// refused for lack of capacity, which is never remembered as a failure:
/// the next request may find room.
struct Failure {
    error: FetchError,
    busy: bool,
    /// The host has an address the SSRF checks refuse, so not even a cached
    /// copy of its document is served.
    unsafe_host: bool,
}

impl Failure {
    fn failed(message: impl Into<String>) -> Self {
        FetchError::new(message).into()
    }

    fn unreachable(message: impl Into<String>) -> Self {
        FetchError::temporary(message).into()
    }

    fn busy(message: impl Into<String>) -> Self {
        Self {
            busy: true,
            ..Self::unreachable(message)
        }
    }

    fn unsafe_host(message: impl Into<String>) -> Self {
        Self {
            unsafe_host: true,
            ..Self::failed(message)
        }
    }
}

/// The most memory, in bytes, that a cached document may take.  A body of
/// 5,120 bytes that holds many small JSON values takes up to 100 times its
/// size once it is parsed.
const MAX_FOOTPRINT: usize = 32 << 10;

/// Fetches documents and caches them by the rules of their responses.
///
/// Requests for a URL that is already being fetched wait for that fetch
/// instead of starting another.  Each fetch runs in a task of its own, so a
/// request that hangs up does not fail it for the others; the transport's
/// timeouts bound how long it runs.  The [`Limits`] bound how many run at
/// once, in all and against one registrable domain, and keep some for
/// refreshes of cached documents.  A request that would start one more is
/// refused without a fetch.
///
/// When a refresh of a cached document is refused or fails, the stale
/// document is served instead, for up to the limits' `max_staleness` past
/// its freshness, and after a failure without another fetch for 30
/// seconds.
#[derive(Clone, Debug)]
pub(super) struct DocumentFetcher(Arc<Shared>);

#[derive(Debug)]
struct Shared {
    transport: Arc<dyn Transport>,
    clock: Clock,
    default_ttl: Duration,
    overall_timeout: Duration,
    limits: Limits,
    /// The places of the fetches running, shared with the manager's key
    /// sets.
    slots: FetchSlots,
    warnings: Warnings,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    cache: Cache,
    /// The fetches in progress, by URL.
    inflight: HashMap<String, Inflight>,
}

/// A fetch in progress.
#[derive(Debug)]
struct Inflight {
    /// The channel its outcome is sent on.
    waiting: watch::Receiver<Option<Outcome>>,
    /// Its place in the limits, which it holds until it is removed.
    _slot: FetchSlot,
}

/// What a request for a document does next.
enum Step {
    Done(Outcome),
    Wait(Waiting),
    Lead(Lead, Option<Entry>, Waiting),
}

/// A fetch to wait for, and the copy to serve if it takes long.
struct Waiting {
    outcome: watch::Receiver<Option<Outcome>>,
    stale: Option<Arc<CimdDocument>>,
}

/// How long a request waits for a refresh before it gets the stale copy.
const STALE_WAIT: Duration = Duration::from_secs(2);

/// The task that fetches a URL.  Dropping it, finished or not, takes the
/// URL out of the fetches in progress, so a fetch that panics never leaves
/// a marker that other requests would wait on.
struct Lead {
    shared: Arc<Shared>,
    url: String,
    outcome: watch::Sender<Option<Outcome>>,
}

impl Drop for Lead {
    fn drop(&mut self) {
        self.shared.lock().inflight.remove(&self.url);
    }
}

impl Lead {
    async fn run(self, cached: Option<Entry>) {
        let refreshed = self.shared.refresh(&self.url, cached.as_ref()).await;
        let now = self.shared.clock.now();
        let outcome = match refreshed {
            Ok((doc, entry)) => {
                let cache = &mut self.shared.lock().cache;
                match entry {
                    Some(entry) => cache.store(&self.url, Slot::Document(entry), now),
                    None => cache.remove(&self.url),
                }
                Ok(doc)
            }
            Err(failure) => self.shared.failed(&self.url, cached, failure, now),
        };
        self.outcome.send_replace(Some(outcome));
    }
}

impl DocumentFetcher {
    pub(super) fn new(
        transport: Arc<dyn Transport>,
        clock: Clock,
        cache_size: usize,
        default_ttl: Duration,
        overall_timeout: Duration,
        limits: Limits,
    ) -> Self {
        Self(Arc::new(Shared {
            transport,
            clock,
            default_ttl,
            overall_timeout,
            limits,
            slots: FetchSlots::default(),
            warnings: Warnings::default(),
            state: Mutex::new(State {
                cache: Cache::new(cache_size, limits.max_staleness.as_secs_f64()),
                inflight: HashMap::new(),
            }),
        }))
    }

    /// The document at `url`: from the cache while it is fresh, and
    /// otherwise fetched, revalidated with `If-None-Match` and
    /// `If-Modified-Since` when the cached copy has validators, and
    /// checked.  A document whose `client_id`, without trailing slashes, is
    /// not `url` without trailing slashes is refused, as is one whose
    /// `jwks_uri` the SSRF checks refuse without resolving it.  A failure is
    /// answered again for 10 seconds without a fetch.
    pub(super) async fn fetch(&self, url: &str) -> Outcome {
        let step = self.0.slots.wait(|| self.0.next_step(url)).await?;
        let Waiting { mut outcome, stale } = match step {
            Step::Done(outcome) => return outcome,
            Step::Wait(waiting) => waiting,
            Step::Lead(lead, cached, waiting) => {
                tokio::spawn(lead.run(cached));
                waiting
            }
        };
        // The channel closes without an outcome only when the fetch task
        // panicked or the runtime is shutting down.
        let fetched = async {
            let outcome = outcome.wait_for(Option::is_some).await.ok();
            let outcome = outcome.and_then(|outcome| outcome.clone());
            outcome.unwrap_or(Err(FetchError::temporary("CIMD fetch stopped")))
        };
        let Some(stale) = stale else {
            return fetched.await;
        };
        // The refresh goes on in its own task, and requests until it ends
        // get the stale copy at once.
        let refreshed = tokio::time::timeout(STALE_WAIT, fetched).await;
        refreshed.unwrap_or_else(|_| {
            self.0.serve_stale_for_now(url);
            Ok(stale)
        })
    }

    /// The places of the fetches running, for the manager's key sets to
    /// share.
    pub(super) fn slots(&self) -> FetchSlots {
        self.0.slots.clone()
    }

    #[cfg(test)]
    fn inflight(&self) -> usize {
        self.0.lock().inflight.len()
    }

    #[cfg(test)]
    fn cached(&self, url: &str) -> Option<Slot> {
        self.0.lock().cache.get(url).cloned()
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn max_staleness(&self) -> f64 {
        self.limits.max_staleness.as_secs_f64()
    }

    /// The next step for a request for `url`, or why no fetch has a place and
    /// there is no copy to serve stale.
    fn next_step(self: &Arc<Self>, url: &str) -> Result<Step, FetchError> {
        let mut state = self.lock();
        let now = self.clock.now();
        let max_staleness = self.max_staleness();
        let cached = match state.cache.get(url) {
            Some(Slot::Document(entry)) if entry.is_fresh(now) => {
                return Ok(Step::Done(Ok(entry.doc.clone())));
            }
            Some(Slot::Failed { until, error }) if now < *until => {
                return Ok(Step::Done(Err(error.clone())));
            }
            Some(Slot::Document(entry))
                if now < entry.retry_at && entry.is_usable_stale(now, max_staleness) =>
            {
                return Ok(Step::Done(Ok(entry.doc.clone())));
            }
            Some(Slot::Document(entry)) => Some(entry.clone()),
            _ => None,
        };
        let usable = cached
            .as_ref()
            .filter(|entry| entry.is_usable_stale(now, max_staleness))
            .map(|entry| entry.doc.clone());
        if let Some(inflight) = state.inflight.get(url) {
            let outcome = inflight.waiting.clone();
            return Ok(Step::Wait(Waiting {
                outcome,
                stale: usable,
            }));
        }
        let domain = registrable_domain(url);
        let slot = self
            .slots
            .take(&self.limits, &domain, cached.is_some(), "documents");
        let slot = match slot {
            Ok(slot) => slot,
            Err(busy) => {
                let refused = FetchError::temporary(busy);
                return usable.map(|doc| Step::Done(Ok(doc))).ok_or(refused);
            }
        };
        let (outcome, waiting) = watch::channel(None);
        let inflight = Inflight {
            waiting: waiting.clone(),
            _slot: slot,
        };
        state.inflight.insert(url.to_owned(), inflight);
        let lead = Lead {
            shared: self.clone(),
            url: url.to_owned(),
            outcome,
        };
        let outcome = waiting;
        Ok(Step::Lead(
            lead,
            cached,
            Waiting {
                outcome,
                stale: usable,
            },
        ))
    }

    /// Serves the cached copy of `url` without waiting for its refresh.
    fn serve_stale_for_now(&self, url: &str) {
        let retry_at = self.clock.now() + f64::from(FAILURE_TTL);
        if let Some(Slot::Document(entry)) = self.lock().cache.get_mut(url) {
            entry.retry_at = retry_at;
        }
    }

    /// What a request gets when the refresh of `url` failed at `now`: the
    /// cached document while it may be served stale, which is then served
    /// without a fetch for 10 seconds unless the refresh was only refused
    /// for lack of capacity, and otherwise the failure, which is answered
    /// again for 10 seconds unless it was a refusal.
    fn failed(&self, url: &str, cached: Option<Entry>, failure: Failure, now: f64) -> Outcome {
        let stale = cached
            .filter(|_| !failure.unsafe_host)
            .filter(|entry| entry.is_usable_stale(now, self.max_staleness()));
        let retry_at = if failure.busy {
            0.0
        } else {
            now + f64::from(FAILURE_TTL)
        };
        let slot = match stale {
            Some(entry) => {
                let doc = entry.doc.clone();
                let entry = Entry { retry_at, ..entry };
                self.lock().cache.store(url, Slot::Document(entry), now);
                let client_id = &*shortened(url);
                self.warnings.log(now, |suppressed| {
                    tracing::warn!(client_id, error = %failure.error, suppressed, "CIMD document refresh failed; serving the cached document");
                });
                return Ok(doc);
            }
            None if failure.busy => return Err(failure.error),
            None => Slot::Failed {
                until: retry_at,
                error: failure.error.clone(),
            },
        };
        self.lock().cache.store(url, slot, now);
        Err(failure.error)
    }

    /// Fetches the document, and returns it with the cache entry to store,
    /// or `None` to drop the URL's entry.
    async fn refresh(
        &self,
        url: &str,
        cached: Option<&Entry>,
    ) -> Result<(Arc<CimdDocument>, Option<Entry>), Failure> {
        let mut headers = HeaderMap::new();
        if let Some(etag) = cached.and_then(|entry| entry.etag.clone()) {
            headers.insert(header::IF_NONE_MATCH, etag);
        }
        if let Some(date) = cached.and_then(|entry| entry.last_modified.clone()) {
            headers.insert(header::IF_MODIFIED_SINCE, date);
        }
        let statuses: &[u16] = if headers.is_empty() {
            &[200]
        } else {
            &[200, 304]
        };
        let response = match tokio::time::timeout(
            self.overall_timeout,
            self.transport.get(url, &headers, statuses),
        )
        .await
        {
            Ok(Ok(response)) => response,
            Ok(Err(ssrf::Error::Limited(message))) => return Err(Failure::busy(message)),
            Ok(Err(ssrf::Error::Unsafe(message))) => return Err(Failure::unsafe_host(message)),
            Ok(Err(ssrf::Error::Unavailable(message))) => {
                return Err(Failure::unreachable(message));
            }
            Ok(Err(error)) => return Err(Failure::failed(error.to_string())),
            Err(_) => {
                return Err(Failure::unreachable(format!(
                    "Overall timeout exceeded: {url}"
                )));
            }
        };
        let now = self.clock.now();
        if response.status == 304 {
            let Some(cached) = cached else {
                return Err(Failure::failed(
                    "CIMD server returned 304 Not Modified without cached document",
                ));
            };
            let policy = if has_freshness_headers(&response.headers) {
                CachePolicy::from_headers(&response.headers, now, self.default_ttl)
            } else {
                CachePolicy::carried_over(cached, now)
            };
            return Ok((
                cached.doc.clone(),
                policy.entry(cached.doc.clone(), Some(cached)),
            ));
        }
        let policy = CachePolicy::from_headers(&response.headers, now, self.default_ttl);
        let doc = CimdDocument::from_json(&response.body)
            .map_err(|error| Failure::failed(error.to_string()))?;
        if doc.footprint() > MAX_FOOTPRINT {
            return Err(Failure::failed(
                "CIMD document has too many members to keep in memory",
            ));
        }
        if doc.client_id.trim_end_matches('/') != url.trim_end_matches('/') {
            let message = format!(
                "CIMD client_id mismatch: document says '{}' but was fetched from '{url}'",
                doc.client_id
            );
            return Err(Failure::failed(message));
        }
        if let Some(jwks_uri) = &doc.jwks_uri {
            check_jwks_uri(jwks_uri).map_err(Failure::from)?;
        }
        tracing::debug!(client_id = url, client_name = ?doc.client_name, "CIMD document fetched and validated");
        let doc = Arc::new(doc);
        Ok((doc.clone(), policy.entry(doc, None)))
    }
}

impl From<FetchError> for Failure {
    fn from(error: FetchError) -> Self {
        Self {
            error,
            busy: false,
            unsafe_host: false,
        }
    }
}

/// Refuses a `jwks_uri` that the JWKS fetch would refuse without resolving
/// its host: one that is not https, names port 0, or names an address
/// that [`ssrf::is_allowed`] refuses.  Python also resolves the host here;
/// the fetch of the key set resolves it and checks every address each time
/// it runs, so a name is left to that check.
fn check_jwks_uri(raw: &str) -> Result<(), FetchError> {
    let url = Url::parse(raw).ok();
    let scheme = url.as_ref().map_or("", Url::scheme);
    let address = match url.as_ref().and_then(Url::host) {
        Some(Host::Ipv4(ip)) => Some(IpAddr::V4(ip)),
        Some(Host::Ipv6(ip)) => Some(IpAddr::V6(ip)),
        _ => None,
    };
    let reason = if url.as_ref().and_then(Url::port) == Some(0) {
        "Invalid URL: port 0 is not valid".to_owned()
    } else if scheme != "https" {
        format!("URL must use HTTPS, got: {scheme}")
    } else if address.is_some_and(|ip| !ssrf::is_allowed(ip)) {
        "URL names a blocked IP address".to_owned()
    } else {
        return Ok(());
    };
    Err(FetchError::new(format!(
        "CIMD jwks_uri failed SSRF validation: {reason}"
    )))
}

#[cfg(test)]
mod capacity_tests;
#[cfg(test)]
mod tests;
