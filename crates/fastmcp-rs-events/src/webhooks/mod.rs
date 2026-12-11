//! Webhook delivery: `events/subscribe`, `events/unsubscribe`, and signed
//! POSTs of each subscription's events.

use fastmcp::{CancellationToken, extension::Method};
use tokio_util::task::TaskTracker;

use crate::EventsExtension;

/// Offers webhook delivery on an [`EventsExtension`].
#[derive(Debug, Default)]
pub struct Webhooks {}

impl Webhooks {
    /// The methods webhook delivery serves.
    pub(crate) fn methods(&self, events: &EventsExtension) -> Vec<Method> {
        let _ = events;
        Vec::new()
    }

    /// Starts the sender, which stops when `cancel` is cancelled.
    pub(crate) fn start(
        &self,
        events: &EventsExtension,
        cancel: &CancellationToken,
        tracker: &TaskTracker,
    ) {
        let _ = (events, cancel, tracker);
    }
}
