//! Backend notifications arrive independently of the response.
#![expect(deprecated, reason = "logging remains supported for 2026-07-28")]

use super::wire::Progress;
use crate::{Context, protocol as p};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use tokio::sync::broadcast;

#[derive(Clone)]
enum Event {
    Progress(p::ProgressNotificationParam),
    Log(p::LoggingMessageNotificationParam),
}

#[derive(Default)]
pub(crate) struct Relay(Mutex<State>);

#[derive(Default)]
struct State {
    channel: Option<broadcast::Sender<Event>>,
    /// How many requests have begun to listen.
    begun: u64,
    /// The value of `begun` when a request last ended with no answer.
    abandoned: Option<u64>,
    /// The requests sent on the connection whose ends are not yet dealt
    /// with.
    requests: Vec<Weak<Progress>>,
}

impl Relay {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    // Subscribe before sending, since a fast server may report progress
    // before rmcp gives us a request handle. Slow front clients can miss
    // notifications but cannot stall the backend's reader.
    pub(super) fn listen(self: &Arc<Self>) -> Events {
        let mut state = self.state();
        let began = state.begun;
        state.begun += 1;
        let channel = state
            .channel
            .get_or_insert_with(|| broadcast::Sender::new(64));
        Events {
            receiver: channel.subscribe(),
            relay: Arc::downgrade(self),
            began,
            answered: false,
        }
    }

    /// Follows `request`, whose connection counts as [`busy`](Self::busy)
    /// from its writing until the last copy of the answer drops.
    pub(super) fn follow(&self, request: &mut p::ClientRequest) -> Arc<Progress> {
        let progress = Arc::new(Progress::of(request));
        let mut state = self.state();
        state.requests.retain(|request| request.strong_count() > 0);
        state.requests.push(Arc::downgrade(&progress));
        progress
    }

    /// Whether the backend may have read a request whose end is not yet
    /// dealt with.
    pub(super) fn busy(&self) -> bool {
        let state = self.state();
        let mut requests = state.requests.iter().filter_map(Weak::upgrade);
        requests.any(|request| request.begun())
    }

    pub(super) fn progress(&self, params: &p::ProgressNotificationParam) {
        if let Some(channel) = &self.state().channel {
            let _ = channel.send(Event::Progress(params.clone()));
        }
    }

    pub(super) fn log(&self, params: &p::LoggingMessageNotificationParam) {
        // Logs have no token. Hold the lock until the send, so no request
        // can subscribe between counting the listeners and publishing.
        let state = self.state();
        if let Some(channel) = &state.channel
            && channel.receiver_count() == 1
            && state.abandoned.is_none()
        {
            let _ = channel.send(Event::Log(params.clone()));
        }
    }

    // The backend may still be working on a request that ended with no
    // answer, such as a cancelled one, so a log could be that request's.
    // An answer to a request that began later shows that the backend has
    // read past the cancellation.
    fn ended(&self, began: u64, answered: bool) {
        let mut state = self.state();
        if !answered {
            state.abandoned = Some(state.begun);
        } else if state.abandoned.is_some_and(|at| at <= began) {
            state.abandoned = None;
        }
    }
}

/// What the backend sends while one request is in flight.
pub(super) struct Events {
    receiver: broadcast::Receiver<Event>,
    relay: Weak<Relay>,
    began: u64,
    answered: bool,
}

impl Drop for Events {
    fn drop(&mut self) {
        if let Some(relay) = self.relay.upgrade() {
            relay.ended(self.began, self.answered);
        }
    }
}

impl Events {
    /// The backend has answered the request, so it sends no more for it.
    pub(super) fn answered(&mut self) {
        self.answered = true;
    }

    pub(super) async fn relay(&mut self, ctx: &Context, token: &p::ProgressToken) {
        use broadcast::error::RecvError;
        loop {
            match self.receiver.recv().await {
                Err(RecvError::Closed) => break,
                Ok(Event::Progress(p)) if &p.progress_token == token => {
                    ctx.report_progress(p.progress, p.total, p.message.as_deref())
                        .await;
                }
                Ok(Event::Progress(_)) | Err(RecvError::Lagged(_)) => {}
                Ok(Event::Log(message)) => ctx.forward_log(message).await,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Arc, Events, Relay, p};
    use crate::{
        Context, FastMCP,
        client::{
            Client,
            probe::{self, Probe},
        },
        providers::Provider,
        proxy::{Cache, ProxyProvider, tests::context},
    };
    use tokio_util::sync::CancellationToken;

    fn log(relay: &Relay) {
        relay.log(&p::LoggingMessageNotificationParam::new(
            p::LoggingLevel::Info,
            serde_json::json!("private"),
        ));
    }

    fn hears(relay: &Relay, events: &mut Events) -> bool {
        log(relay);
        events.receiver.try_recv().is_ok()
    }

    #[tokio::test]
    async fn a_refresh_cannot_send_logs_to_a_concurrent_request() {
        let backend = FastMCP::new("logs");
        let client = Client::connect(&backend).await.unwrap();
        {
            let relay = &client.connection().handlers.relay;
            let mut other = relay.listen();
            let mut refresh = std::pin::pin!(Cache::<p::Tool>::load(&client, None));
            assert!(futures::poll!(&mut refresh).is_pending());
            assert!(!hears(relay, &mut other));
            refresh.await.unwrap();
            assert!(hears(relay, &mut other));
        }
        client.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_refresh_that_fails_vouches_for_no_later_log() {
        let (client, server) = probe::connect(Probe::tools_only(), Client::builder()).await;
        let client = client.unwrap();
        let relay = client.connection().handlers.relay.clone();
        server.abort();

        let refreshed = Cache::<p::Tool>::load(&client, None).await;

        assert!(refreshed.is_err());
        assert!(!hears(&relay, &mut relay.listen()));
    }

    #[tokio::test]
    async fn a_cancelled_requests_logs_do_not_reach_the_next_caller() {
        let (client, server) = probe::connect(Probe::tools_only(), Client::builder()).await;
        let client = client.unwrap();
        let relay = client.connection().handlers.relay.clone();
        let proxy = ProxyProvider::new(client);
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        let gateway = FastMCP::new("front").handle();
        let ctx = Context::detached(&gateway, context().snapshot(), (), cancelled).unwrap();
        let request = p::CallToolRequestParams::new("never");
        let client = proxy.client(&context()).await.unwrap();
        let request = p::ClientRequest::CallToolRequest(p::CallToolRequest::new(request));
        assert!(
            super::super::forward::send(&client, &ctx, request)
                .await
                .is_err()
        );

        let mut next = relay.listen();
        assert!(!hears(&relay, &mut next));
        next.answered();
        drop(next);
        assert!(hears(&relay, &mut relay.listen()));

        let answered = p::CallToolRequestParams::new("meta");
        assert!(proxy.call_tool(answered, context()).await.is_ok());
        assert!(hears(&relay, &mut relay.listen()));
        drop((client, proxy));
        server.await.unwrap();
    }

    #[test]
    fn an_answer_to_an_earlier_request_does_not_vouch_for_the_backend() {
        let relay = Arc::new(Relay::default());
        let mut earlier = relay.listen();
        drop(relay.listen());
        earlier.answered();
        drop(earlier);

        assert!(!hears(&relay, &mut relay.listen()));
    }
}
