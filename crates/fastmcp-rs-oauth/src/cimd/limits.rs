//! How many document fetches may run at once, and against whom.  A fetch
//! can take its whole timeout when the server answers slowly, so without
//! these limits a few requests that name slow servers would hold every
//! fetch the manager allows and lock out every client whose document is
//! not cached.  Python has no limits.

use std::{
    collections::HashMap,
    net::IpAddr,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use fastmcp_auth::ssrf::ConnectGate;
use tokio::sync::Notify;
use url::{Host, Url};

/// The limits a [`DocumentFetcher`](super::fetcher::DocumentFetcher)
/// enforces.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Limits {
    /// The most fetches of new documents and key sets that run at once.
    pub(super) max_fetches: usize,
    /// The most refreshes of documents already in the cache that run at
    /// once, which are apart from the others, so that refreshes go on while
    /// new URLs take every place of theirs.
    pub(super) max_refreshes: usize,
    /// The most fetches that run at once against one registrable domain,
    /// so that every slow fetch needs a domain of its own, not just a name
    /// under one.  Refreshes of cached documents have a share of their own,
    /// so slow new URLs at a domain do not stop them.
    pub(super) per_domain: usize,
    /// How long past its freshness a cached document is still served when
    /// its refresh is refused or fails.
    pub(super) max_staleness: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_fetches: 128,
            max_refreshes: 64,
            per_domain: 4,
            max_staleness: Duration::from_hours(1),
        }
    }
}

/// How often one message that a request from anyone can cause is logged as a
/// warning: this many times in this many seconds.
const MAX_WARNINGS: u32 = 10;
const WARNINGS_INTERVAL: f64 = 60.0;

/// Limits how often one message is logged, so that a flood of requests does
/// not flood the log.
#[derive(Debug, Default)]
pub(super) struct Warnings(Mutex<Window>);

#[derive(Debug, Default)]
struct Window {
    since: f64,
    logged: u32,
    suppressed: u64,
}

impl Warnings {
    /// Calls `log` unless the message was logged often enough of late, and
    /// says whether it did.  `log` gets how many the last interval left out,
    /// if any.
    pub(super) fn log(&self, now: f64, log: impl FnOnce(Option<u64>)) -> bool {
        let mut window = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let mut left_out = 0;
        if now - window.since >= WARNINGS_INTERVAL {
            left_out = window.suppressed;
            *window = Window {
                since: now,
                ..Window::default()
            };
        }
        let due = window.logged < MAX_WARNINGS;
        window.logged += u32::from(due);
        window.suppressed += u64::from(!due);
        drop(window);
        if due {
            log((left_out > 0).then_some(left_out));
        }
        due
    }
}

/// How long a fetch waits for a place.
const PLACE_WAIT: Duration = Duration::from_secs(5);

/// The fetches one manager is running, documents and key sets together,
/// so that [`Limits`] bound them all: a client cannot get twice the share
/// by naming a slow server as both its document's host and its key set's.
#[derive(Clone, Debug, Default)]
pub(super) struct FetchSlots {
    running: Arc<Mutex<Running>>,
    freed: Arc<Notify>,
}

#[derive(Debug, Default)]
struct Running {
    /// How many fetches run against each registrable domain that are not
    /// refreshes, and how many that are.
    by_domain: HashMap<(String, bool), usize>,
    /// How many of either run in all.
    new: usize,
    refreshes: usize,
}

/// One running fetch's place, given back when it drops.
#[derive(Debug)]
pub(super) struct FetchSlot {
    slots: FetchSlots,
    domain: String,
    refresh: bool,
}

impl FetchSlots {
    /// A place for one more fetch against `domain` of `what` (`documents`
    /// or `key sets`, for the refusal), or why there is none: every fetch
    /// of its kind, a refresh or not, is taken, or the domain has its share.
    pub(super) fn take(
        &self,
        limits: &Limits,
        domain: &str,
        refresh: bool,
        what: &str,
    ) -> Result<FetchSlot, String> {
        let mut running = self.lock();
        let share = (domain.to_owned(), refresh);
        let in_domain = running.by_domain.get(&share).copied().unwrap_or(0);
        let (all, most) = if refresh {
            (running.refreshes, limits.max_refreshes)
        } else {
            (running.new, limits.max_fetches)
        };
        if all >= most {
            return Err(format!("Too many CIMD {what} are being fetched at once"));
        }
        if in_domain >= limits.per_domain {
            return Err(format!(
                "Too many CIMD {what} from {domain} are being fetched at once"
            ));
        }
        *running.by_domain.entry(share).or_default() += 1;
        running.refreshes += usize::from(refresh);
        running.new += usize::from(!refresh);
        Ok(FetchSlot {
            slots: self.clone(),
            domain: domain.to_owned(),
            refresh,
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Running> {
        // Each change is complete before anything that can panic.
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `attempt` until it takes a place, for a few seconds at most, and
    /// then fails with its last refusal.
    pub(super) async fn wait<T, E>(
        &self,
        mut attempt: impl FnMut() -> Result<T, E>,
    ) -> Result<T, E> {
        let deadline = tokio::time::Instant::now() + PLACE_WAIT;
        loop {
            // Listens before it looks, so that it misses no place given back
            // in between.
            let mut freed = std::pin::pin!(self.freed.notified());
            freed.as_mut().enable();
            let refused = match attempt() {
                Ok(taken) => return Ok(taken),
                Err(refused) => refused,
            };
            if tokio::time::timeout_at(deadline, freed).await.is_err() {
                return Err(refused);
            }
        }
    }

    /// How many fetches run in all.
    #[cfg(test)]
    pub(super) fn running(&self) -> usize {
        let running = self.lock();
        running.new + running.refreshes
    }
}

impl Drop for FetchSlot {
    fn drop(&mut self) {
        let mut running = self.slots.lock();
        let share = (self.domain.clone(), self.refresh);
        let count = running.by_domain.entry(share).or_default();
        *count = count.saturating_sub(1);
        running.by_domain.retain(|_, count| *count > 0);
        running.refreshes -= usize::from(self.refresh);
        running.new -= usize::from(!self.refresh);
        drop(running);
        self.slots.freed.notify_waiters();
    }
}

/// The registrable domain of `url`'s host by the public suffix list, such
/// as `example.co.uk` for `a.b.example.co.uk`, or the host itself for an
/// address or a name that is a public suffix.  Case and a trailing dot do
/// not make a second domain.
pub(super) fn registrable_domain(url: &str) -> String {
    let host = Url::parse(url)
        .ok()
        .and_then(|url| url.host().map(|h| h.to_owned()));
    let Some(host) = host else {
        return String::new();
    };
    let Host::Domain(name) = host else {
        return host.to_string();
    };
    let name = name.to_ascii_lowercase();
    let name = name.trim_end_matches('.');
    psl::domain_str(name).unwrap_or(name).to_owned()
}

/// The most document and key set fetches that run at once against one
/// address.
///
/// It is eight times the per-domain limit because many unrelated sites
/// share an address on CDNs and static hosts: at 4, an attacker with one
/// slow domain on a shared address locked out every new client hosted
/// there.  The limit is meant for one attacker who points many domains at
/// a server of their own, and the per-domain limit already makes them use
/// a domain for every 4 fetches, so 32 at one address costs them 8
/// domains.  Counting only addresses that few domains share would cost
/// them nothing: their own address would count as shared once they
/// pointed enough domains at it.
pub(super) const FETCHES_PER_ADDRESS: usize = 32;

/// A [`ConnectGate`] that admits a fetch only while every address it may
/// dial has fewer than `limit` fetches running, so that many names
/// pointing at one slow server share its limit.  A fetch counts against
/// each of its addresses until it ends.
#[derive(Debug)]
pub(super) struct AddressLimits {
    limit: usize,
    running: Arc<Mutex<HashMap<IpAddr, usize>>>,
}

impl AddressLimits {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            limit,
            running: Arc::default(),
        }
    }
}

/// A fetch's admission: it counts against its addresses until it drops.
struct Admission {
    addrs: Vec<IpAddr>,
    running: Arc<Mutex<HashMap<IpAddr, usize>>>,
}

impl Drop for Admission {
    fn drop(&mut self) {
        let mut running = self.running.lock().unwrap_or_else(PoisonError::into_inner);
        for ip in &self.addrs {
            let count = running.entry(*ip).or_default();
            *count = count.saturating_sub(1);
            if *count == 0 {
                running.remove(ip);
            }
        }
    }
}

impl ConnectGate for AddressLimits {
    fn admit(&self, addrs: &[IpAddr]) -> Result<Box<dyn Send>, String> {
        let mut running = self.running.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(busy) = addrs
            .iter()
            .find(|ip| running.get(*ip).copied().unwrap_or(0) >= self.limit)
        {
            return Err(format!(
                "Too many CIMD documents are being fetched from {busy} at once"
            ));
        }
        let mut addrs = addrs.to_vec();
        addrs.sort_unstable();
        addrs.dedup();
        for ip in &addrs {
            *running.entry(*ip).or_default() += 1;
        }
        Ok(Box::new(Admission {
            addrs,
            running: self.running.clone(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::net::IpAddr;

    use fastmcp_auth::ssrf::ConnectGate as _;
    use rstest::rstest;

    use super::{AddressLimits, FETCHES_PER_ADDRESS, Limits, registrable_domain};

    #[rstest]
    #[case::subdomain("https://h7.attacker.example.com/c.json", "example.com")]
    #[case::two_label_suffix("https://a.b.example.co.uk/c.json", "example.co.uk")]
    #[case::private_suffix("https://someone.github.io/c.json", "someone.github.io")]
    #[case::upper_case("https://H1.Example.COM/c.json", "example.com")]
    #[case::trailing_dot("https://h1.example.com./c.json", "example.com")]
    #[case::address("https://203.0.113.7/c.json", "203.0.113.7")]
    #[case::public_suffix_itself("https://co.uk/c.json", "co.uk")]
    #[case::not_a_url("not a url", "")]
    fn fetches_are_counted_by_registrable_domain(#[case] url: &str, #[case] domain: &str) {
        assert_eq!(registrable_domain(url), domain);
    }

    fn ips(list: &[&str]) -> Vec<IpAddr> {
        list.iter().map(|ip| ip.parse().unwrap()).collect()
    }

    #[test]
    fn an_address_takes_at_most_its_limit_of_fetches() {
        let limits = AddressLimits::new(2);
        let first = limits.admit(&ips(&["203.0.113.1"]));
        let second = limits.admit(&ips(&["203.0.113.1", "203.0.113.2"]));
        let third = limits.admit(&ips(&["203.0.113.2", "203.0.113.1"]));
        let other = limits.admit(&ips(&["203.0.113.2"]));
        assert_eq!(
            (first.is_ok(), second.is_ok(), third.err(), other.is_ok()),
            (
                true,
                true,
                Some(
                    "Too many CIMD documents are being fetched from 203.0.113.1 at once".to_owned()
                ),
                true
            )
        );
    }

    /// One domain's share of fetches on a CDN's addresses leaves room for
    /// the other sites behind them.
    #[test]
    fn one_domains_fetches_do_not_lock_out_a_shared_address() {
        let limits = AddressLimits::new(FETCHES_PER_ADDRESS);
        let cdn = ips(&["104.16.1.1", "104.16.2.2"]);
        let held: Vec<_> = (0..Limits::default().per_domain)
            .map(|_| limits.admit(&cdn).unwrap())
            .collect();
        let other_site = limits.admit(&ips(&["104.16.2.2"]));
        assert_eq!((held.len(), other_site.is_ok()), (4, true));
    }

    #[test]
    fn a_finished_fetch_frees_its_addresses() {
        let limits = AddressLimits::new(1);
        let first = limits.admit(&ips(&["203.0.113.1", "203.0.113.1"]));
        drop(first);
        let again = limits.admit(&ips(&["203.0.113.1"]));
        assert!(again.is_ok());
        assert!(limits.running.lock().unwrap().values().all(|n| *n == 1));
    }
}
