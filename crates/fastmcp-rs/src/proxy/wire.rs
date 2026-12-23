//! What passes over a client's transport, seen where it happens.
//!
//! rmcp hands each notification to a task of its own, so a handler can run
//! after the answer that followed the notification, when the request it
//! belongs to has ended and another caller's has begun. And rmcp reports a
//! connection that closed the same way whether or not a request was
//! written. The transport sees both in order.

use super::Relay;
use crate::protocol as p;
use rmcp::{
    RoleClient,
    model::{GetExtensions, JsonRpcMessage},
    service::{RxJsonRpcMessage, TxJsonRpcMessage},
    transport::Transport,
};
use std::{
    borrow::Cow,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::watch;

/// A transport that tells the connection's [`Relay`] of each notification
/// and each request's [`Delivery`] how far it got.
pub(crate) struct Observed<T> {
    transport: T,
    relay: Arc<Relay>,
    /// Set once a message was given up while it was sent, which can leave
    /// the rest of it in rmcp's buffer, for the next write to include.
    abandoned: Arc<AtomicBool>,
}

impl<T> Observed<T> {
    pub(crate) fn new(transport: T, relay: Arc<Relay>) -> Self {
        Self {
            transport,
            relay,
            abandoned: Arc::default(),
        }
    }
}

impl<T: Transport<RoleClient>> Transport<RoleClient> for Observed<T> {
    type Error = T::Error;

    fn name() -> Cow<'static, str> {
        T::name()
    }

    fn send(
        &mut self,
        mut item: TxJsonRpcMessage<RoleClient>,
    ) -> impl Future<Output = Result<(), T::Error>> + Send + 'static {
        let delivery = delivery(&mut item);
        let whole = delivery.is_some() && written_whole(&item);
        let writing = self.transport.send(item);
        let abandoned = Arc::clone(&self.abandoned);
        async move {
            let mut writing = std::pin::pin!(writing);
            // Declared after the write, so it drops before the write does
            // and lets another begin.
            let unfinished = Unfinished(&abandoned);
            let sent = writing.as_mut().await;
            std::mem::forget(unfinished);
            if let Some(delivery) = delivery {
                let unwritten = sent.is_err() && whole && !abandoned.load(Ordering::SeqCst);
                delivery.reached(if unwritten {
                    Step::Unwritten
                } else {
                    Step::Written
                });
            }
            sent
        }
    }

    async fn receive(&mut self) -> Option<RxJsonRpcMessage<RoleClient>> {
        let message = self.transport.receive().await;
        if let Some(JsonRpcMessage::Notification(message)) = &message {
            match &message.notification {
                p::ServerNotification::ProgressNotification(n) => self.relay.progress(&n.params),
                p::ServerNotification::LoggingMessageNotification(n) => self.relay.log(&n.params),
                _ => {}
            }
        }
        message
    }

    async fn close(&mut self) -> Result<(), T::Error> {
        self.transport.close().await
    }
}

/// Marks its flag when dropped, as a send that is given up drops it.
struct Unfinished<'a>(&'a AtomicBool);

impl Drop for Unfinished<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// How many bytes one write to a pipe puts there all together or not at
/// all: `PIPE_BUF`, which POSIX requires to be at least 512 bytes. Windows
/// promises nothing about a write that fails.
const ATOMIC_PIPE_WRITE: usize = if cfg!(windows) {
    0
} else if cfg!(target_os = "linux") {
    4096
} else {
    512
};

/// Whether a pipe takes `item` whole or not at all. rmcp writes a message
/// and its newline from one buffer, so one that fits goes in one write. A
/// longer one can leave all but its newline in the pipe when it fails, which
/// is enough for a program to act on.
fn written_whole(item: &TxJsonRpcMessage<RoleClient>) -> bool {
    let mut pipe = [0; ATOMIC_PIPE_WRITE];
    let room = ATOMIC_PIPE_WRITE.saturating_sub("\n".len());
    serde_json::to_writer(&mut pipe[..room], item).is_ok()
}

/// Takes the delivery a request carries, and marks its writing begun.
fn delivery(item: &mut TxJsonRpcMessage<RoleClient>) -> Option<Delivery> {
    let JsonRpcMessage::Request(message) = item else {
        return None;
    };
    let delivery = message.request.extensions_mut().remove::<Delivery>()?;
    delivery.reached(Step::Writing);
    Some(delivery)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Queued,
    Writing,
    /// The backend may have read it, or enough of it to act on.
    Written,
    /// The write failed and put none of it in the pipe.
    Unwritten,
}

/// The sending side of a request's progress to the backend, which travels
/// with the request in this process and is never serialized.
#[derive(Clone, Debug)]
struct Delivery(watch::Sender<Step>);

impl Delivery {
    fn reached(&self, step: Step) {
        self.0.send_replace(step);
    }
}

/// How far a request got on its way to the backend.
#[derive(Debug)]
pub(super) struct Progress(watch::Receiver<Step>);

impl Progress {
    /// Follows `request` from here on.
    pub(super) fn of(request: &mut p::ClientRequest) -> Self {
        let (sender, receiver) = watch::channel(Step::Queued);
        request.extensions_mut().insert(Delivery(sender));
        Self(receiver)
    }

    /// Whether a request that failed cannot have been read by the backend.
    /// This waits for a write in progress.
    pub(super) async fn never_arrived(&self) -> bool {
        let settled = |step: &Step| matches!(step, Step::Written | Step::Unwritten);
        // An error means that no one will write the request any more.
        let _ = self.0.clone().wait_for(settled).await;
        !self.begun()
    }

    /// Whether the backend may have read some of the request by now.
    pub(super) fn begun(&self) -> bool {
        matches!(*self.0.borrow(), Step::Writing | Step::Written)
    }
}

#[cfg(test)]
mod tests {
    use super::{Delivery, Observed, Progress, Step, Transport, p, watch};
    use rmcp::{
        RoleClient,
        service::{RxJsonRpcMessage, TxJsonRpcMessage},
    };
    use std::io;

    #[rstest::rstest]
    #[case::never_sent(Step::Queued, true)]
    #[case::put_nowhere(Step::Unwritten, true)]
    #[case::cut_off_while_writing(Step::Writing, false)]
    #[case::written(Step::Written, false)]
    #[tokio::test]
    async fn only_a_request_that_was_not_written_never_arrived(
        #[case] last: Step,
        #[case] expected: bool,
    ) {
        let (sender, receiver) = watch::channel(Step::Queued);
        let delivery = Delivery(sender);
        delivery.reached(last);
        drop(delivery);

        assert_eq!(Progress(receiver).never_arrived().await, expected);
    }

    /// The input of a program that has exited.
    struct Broken;

    impl Transport<RoleClient> for Broken {
        type Error = io::Error;

        fn send(
            &mut self,
            _: TxJsonRpcMessage<RoleClient>,
        ) -> impl Future<Output = io::Result<()>> + Send + 'static {
            let yielded = tokio::task::yield_now();
            futures::FutureExt::map(yielded, |()| Err(io::ErrorKind::BrokenPipe.into()))
        }

        fn receive(&mut self) -> impl Future<Output = Option<RxJsonRpcMessage<RoleClient>>> + Send {
            std::future::ready(None)
        }

        fn close(&mut self) -> impl Future<Output = io::Result<()>> + Send {
            std::future::ready(Ok(()))
        }
    }

    /// A call whose message, newline included, is `size` bytes long.
    fn call(size: usize) -> (TxJsonRpcMessage<RoleClient>, Progress) {
        let message = |padding: usize| {
            let params = p::CallToolRequestParams::new("x".repeat(padding));
            let mut request = p::ClientRequest::CallToolRequest(p::CallToolRequest::new(params));
            let progress = Progress::of(&mut request);
            let id = p::RequestId::Number(1);
            (
                TxJsonRpcMessage::<RoleClient>::request(request, id),
                progress,
            )
        };
        let shortest = serde_json::to_vec(&message(0).0).unwrap().len() + 1;
        message(size - shortest)
    }

    /// A pipe takes a write of up to `PIPE_BUF` bytes whole or not at all.
    /// A program may have read all of a longer one but the newline.
    #[cfg(target_os = "linux")]
    #[rstest::rstest]
    #[case::fits(4096, true)]
    #[case::one_byte_over(4097, false)]
    #[tokio::test]
    async fn a_failed_write_is_certain_only_when_the_pipe_takes_it_whole(
        #[case] size: usize,
        #[case] unread: bool,
    ) {
        let mut transport = Observed::new(Broken, super::Arc::default());
        let (message, progress) = call(size);

        transport.send(message).await.unwrap_err();

        assert_eq!(progress.never_arrived().await, unread);
        assert!(transport.receive().await.is_none());
        transport.close().await.unwrap();
    }

    /// rmcp keeps the rest of a message whose sender gave up, and writes it
    /// together with the next one.
    #[tokio::test]
    async fn a_failed_write_after_an_abandoned_one_is_not_certain() {
        let mut transport = Observed::new(Broken, super::Arc::default());
        let abandoned = Box::pin(transport.send(call(400).0));
        assert!(futures::FutureExt::now_or_never(abandoned).is_none());
        let (message, progress) = call(400);

        transport.send(message).await.unwrap_err();

        assert!(!progress.never_arrived().await);
    }
}
