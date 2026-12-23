use super::{ProxyTarget, Result, Target, forward};
use crate::{client::Client, middleware::RequestError};
use std::{
    env, fmt,
    process::Command,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use tokio::time::Instant;

#[cfg(not(windows))]
const INHERIT: &[&str] = &["HOME", "LOGNAME", "PATH", "SHELL", "TERM", "USER"];
#[cfg(windows)]
const INHERIT: &[&str] = &[
    "APPDATA",
    "HOMEDRIVE",
    "HOMEPATH",
    "LOCALAPPDATA",
    "PATH",
    "PATHEXT",
    "PROCESSOR_ARCHITECTURE",
    "SYSTEMDRIVE",
    "SYSTEMROOT",
    "TEMP",
    "USERNAME",
    "USERPROFILE",
];

/// A lazy stdio backend with a bounded startup time and one shared process.
pub struct ProxyCommand {
    command: Command,
    timeout: Duration,
    process: Mutex<Process>,
    /// Held while the program starts, so that requests share one start.
    starting: tokio::sync::Mutex<()>,
    shutdown: tokio::sync::watch::Sender<()>,
}

impl fmt::Debug for ProxyCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyCommand")
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

/// The running program, and what decides when the next one may start.
#[derive(Default)]
struct Process {
    client: Option<Arc<Client>>,
    /// Whether a request to the running program has succeeded.
    answered: bool,
    /// The starts that failed and the programs that exited, other than
    /// while idle, since a request last succeeded.
    failures: u32,
    retry: Option<Instant>,
}

impl Process {
    /// The running program's client, or none when a program may start now.
    fn running(&mut self) -> Result<Option<Arc<Client>>> {
        if let Some(client) = self.client.clone() {
            if !client.peer().is_transport_closed() {
                return Ok(Some(client));
            }
            self.exited(&client, false);
        }
        let wait = self
            .retry
            .map(|at| at.saturating_duration_since(Instant::now()));
        match wait.filter(|wait| !wait.is_zero()) {
            Some(wait) => Err(RequestError::new(format!(
                "The backend keeps failing, retry in {wait:?}"
            ))),
            None => Ok(None),
        }
    }

    /// Forgets `client`, whose program has exited. That is a failure unless
    /// the program had answered a request and was idle. The requests that
    /// one exit cuts off count it once, and an exit says nothing about a
    /// later program.
    fn exited(&mut self, client: &Arc<Client>, during_request: bool) {
        let running = self
            .client
            .take_if(|current| Arc::ptr_eq(current, client))
            .is_some();
        let idle = !during_request && !client.connection().handlers.relay.busy();
        if running && !(idle && self.answered) {
            self.failed();
        }
    }

    fn failed(&mut self) {
        self.failures = self.failures.saturating_add(1);
        self.retry = Some(Instant::now() + restart_delay(self.failures));
    }
}

/// How long to wait before the next start after `failures` in a row: none
/// after the first, so that a program that exits now and then comes back
/// at once.
fn restart_delay(failures: u32) -> Duration {
    let Some(doublings) = failures.checked_sub(2) else {
        return Duration::ZERO;
    };
    let delay = Duration::from_millis(100) * 2_u32.saturating_pow(doublings);
    delay.min(Duration::from_secs(30))
}

impl ProxyCommand {
    /// Use the program, arguments, directory and explicit environment entries
    /// of a command. Only the MCP SDK's standard environment is inherited.
    pub fn new(command: Command) -> Self {
        Self {
            command,
            timeout: Duration::from_secs(60),
            process: Mutex::default(),
            starting: tokio::sync::Mutex::default(),
            shutdown: tokio::sync::watch::Sender::new(()),
        }
    }

    /// How long to allow for backend discovery, by default one minute.
    #[must_use]
    pub fn start_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    fn process(&self) -> MutexGuard<'_, Process> {
        self.process.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn program(&self) -> Result<Command> {
        let mut program = Command::new(self.command.get_program());
        program.args(self.command.get_args()).env_clear();
        if let Some(dir) = self.command.get_current_dir() {
            program.current_dir(dir);
        }
        program.envs(INHERIT.iter().filter_map(|name| {
            env::var_os(name)
                .filter(|value| !value.as_encoded_bytes().starts_with(b"()"))
                .map(|value| (name, value))
        }));
        for (key, value) in self.command.get_envs() {
            if key.is_empty() || key.as_encoded_bytes().contains(&b'=') {
                return Err(RequestError::new("Invalid program environment key"));
            }
            if let Some(value) = value {
                program.env(key, value);
            } else {
                program.env_remove(key);
            }
        }
        Ok(program)
    }

    pub(super) async fn connect(&self) -> Result<Arc<Client>> {
        let mut shutdown = self.shutdown.subscribe();
        tokio::select! {
            biased;
            _ = shutdown.changed() => Err(forward::failed()),
            client=self.start() => client,
        }
    }

    async fn start(&self) -> Result<Arc<Client>> {
        // Only requests that need this program wait on its discovery. Each
        // waiter, including the one starting the process, can cancel independently.
        let _starting = self.starting.lock().await;
        if let Some(client) = self.process().running()? {
            return Ok(client);
        }
        let started = Client::builder()
            .init_timeout(self.timeout)
            .connect(self.program()?)
            .await;
        let mut process = self.process();
        let client = started.map_err(|_| {
            process.failed();
            forward::failed()
        })?;
        let client = Arc::new(client);
        process.client = Some(client.clone());
        process.answered = false;
        Ok(client)
    }

    /// Counts the end of a request on `client`, with its failure if it had
    /// one. Only a success shows that the program works.
    pub(super) fn ended(&self, client: &Arc<Client>, failure: Option<&forward::Failure>) {
        let mut process = self.process();
        match failure {
            None => {
                process.failures = 0;
                let current = process.client.as_ref();
                process.answered |= current.is_some_and(|current| Arc::ptr_eq(current, client));
            }
            Some(failure) if failure.disconnected => {
                process.exited(client, !failure.never_arrived);
            }
            Some(_) => {}
        }
    }

    pub(super) async fn stop(&self) {
        self.shutdown.send_replace(());
        let _starting = self.starting.lock().await;
        let client = self.process().client.take();
        if let Some(client) = client.and_then(Arc::into_inner) {
            let _ = tokio::time::timeout(Duration::from_secs(2), client.close()).await;
        }
    }
}

impl From<Command> for ProxyTarget {
    fn from(command: Command) -> Self {
        ProxyCommand::new(command).into()
    }
}

impl From<ProxyCommand> for ProxyTarget {
    fn from(command: ProxyCommand) -> Self {
        Self(Target::Command(Box::new(command)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        client::probe::{self, Probe},
        protocol::{self as p, CallToolRequestParams},
        proxy::tests::context,
    };

    #[rstest::rstest]
    #[case::none(0, 0)]
    #[case::the_first(1, 0)]
    #[case::the_second(2, 100)]
    #[case::the_third(3, 200)]
    #[case::the_longest_doubled(10, 25_600)]
    #[case::the_limit(11, 30_000)]
    #[case::far_past_the_limit(u32::MAX, 30_000)]
    fn the_delay_doubles_from_the_second_failure(#[case] failures: u32, #[case] millis: u64) {
        assert_eq!(restart_delay(failures), Duration::from_millis(millis));
    }

    /// A program that is running, and whether a request to it succeeded.
    async fn running(answered: bool, failures: u32) -> (Process, Arc<Client>) {
        let (client, server) = probe::connect(Probe::tools_only(), Client::builder()).await;
        server.abort();
        let client = Arc::new(client.unwrap());
        let process = Process {
            client: Some(client.clone()),
            answered,
            failures,
            retry: None,
        };
        (process, client)
    }

    /// Waits until `client` knows that its program has exited.
    async fn gone(client: &Client) {
        while !client.peer().is_transport_closed() {
            tokio::task::yield_now().await;
        }
    }

    #[rstest::rstest]
    #[case::idle(true, false, 0)]
    #[case::before_any_answer(false, false, 1)]
    #[case::during_the_request(true, true, 1)]
    #[tokio::test]
    async fn only_an_idle_exit_after_an_answer_is_no_failure(
        #[case] answered: bool,
        #[case] during_request: bool,
        #[case] failures: u32,
    ) {
        let (mut process, client) = running(answered, 0).await;

        process.exited(&client, during_request);
        // The other requests that the exit cut off do not count it again.
        process.exited(&client, true);

        assert_eq!(process.failures, failures);
    }

    fn unanswered_call() -> p::ClientRequest {
        let params = CallToolRequestParams::new("never");
        p::ClientRequest::CallToolRequest(p::CallToolRequest::new(params))
    }

    /// The other request finds the program gone before the one that the
    /// program died with has said so.
    #[tokio::test]
    async fn an_exit_during_a_request_counts_before_that_request_says_so() {
        let (client, server) = probe::connect(Probe::tools_only(), Client::builder()).await;
        let client = Arc::new(client.unwrap());
        let mut process = Process {
            client: Some(client.clone()),
            answered: true,
            ..Process::default()
        };
        let ctx = context();
        let sent = forward::send(&client, &ctx, unanswered_call());
        let (failure, ()) = tokio::join!(sent, async {
            while !client.connection().handlers.relay.busy() {
                tokio::task::yield_now().await;
            }
            server.abort();
        });
        gone(&client).await;

        assert!(process.running().unwrap().is_none());

        assert_eq!(process.failures, 1, "{failure:?}");
        drop(failure);
    }

    /// Two requests at once find that an idle program had exited.
    #[tokio::test]
    async fn an_idle_exit_that_two_requests_find_is_no_failure() {
        let (process, client) = running(true, 0).await;
        gone(&client).await;
        let command = ProxyCommand::new(Command::new("unused"));
        *command.process() = process;
        let ctx = context();
        let send = || forward::send(&client, &ctx, unanswered_call());
        let (first, second) = tokio::join!(send(), send());

        command.ended(&client, first.as_ref().err());
        command.ended(&client, second.as_ref().err());

        assert_eq!(command.process().failures, 0);
    }

    #[tokio::test]
    async fn a_program_that_runs_is_used_again() {
        let (client, _server) = probe::connect(Probe::tools_only(), Client::builder()).await;
        let mut process = Process {
            client: Some(Arc::new(client.unwrap())),
            ..Process::default()
        };

        assert!(process.running().unwrap().is_some());
    }

    /// The proxy sees the exit before the next request does.
    #[rstest::rstest]
    #[case::idle_after_an_answer(true, 1)]
    #[case::before_any_answer(false, 2)]
    #[tokio::test]
    async fn an_exit_seen_before_the_next_request_counts_the_same(
        #[case] answered: bool,
        #[case] failures: u32,
    ) {
        let (mut process, client) = running(answered, 1).await;
        gone(&client).await;

        let next = process.running().map(|client| client.is_some());

        assert_eq!(
            (process.failures, process.client.is_none()),
            (failures, true)
        );
        // One failure leaves no wait, and a second one does.
        assert_eq!(next.ok(), answered.then_some(false));
    }

    #[tokio::test]
    async fn only_a_success_ends_the_count_of_failures() {
        let (process, client) = running(false, 5).await;
        let command = ProxyCommand::new(Command::new("unused"));
        *command.process() = process;
        let refused = forward::Failure::from(forward::failed());

        command.ended(&client, Some(&refused));
        let after_refusal = command.process().failures;
        command.ended(&client, None);
        let process = command.process();

        assert_eq!((after_refusal, process.failures), (5, 0));
        assert!(process.answered);
    }

    /// The program exited before it answered or read anything, for the
    /// second time in a row, so the request may be sent again but not yet.
    /// On Windows nothing shows that it was not read, so it never is.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn sending_an_unread_request_again_waits_for_no_delay_and_skips_none() {
        use crate::{providers::Provider as _, proxy::ProxyProvider};

        let (process, client) = running(false, 1).await;
        let command = ProxyCommand::new(Command::new("nonexistent-fastmcp-program"));
        *command.process() = process;
        let proxy = ProxyProvider::new(command);

        let error = proxy.send_on(&client, &context(), unanswered_call()).await;

        let error = error.unwrap_err().to_string();
        assert!(error.contains("retry in 100ms"), "{error}");
        // A lookup during the delay does not start the program either.
        let call = proxy.call_tool(CallToolRequestParams::new("any"), context());
        let error = call.await.unwrap_err().to_string();
        assert!(error.contains("retry in 100ms"), "{error}");
    }
}
