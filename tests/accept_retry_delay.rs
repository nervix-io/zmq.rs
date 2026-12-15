//! A bound endpoint whose accept fails for a reason of its own, here the process running out of
//! file descriptors, waits its `accept_retry_delay` and then accepts again, so the peer that was
//! waiting gets in.
//!
//! The test lowers the process's descriptor limit, so this file holds this one test: the other
//! tests of the crate run in processes of their own.
#![cfg(all(feature = "tokio-runtime", unix))]

use futures_channel::mpsc;
use futures_util::StreamExt;
use std::os::fd::{AsRawFd, RawFd};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt};
use zeromq::prelude::*;
use zeromq::{Endpoint, PullSocket, SocketEvent, SocketOptions, ZmqError};

/// How long the test waits for something that must happen. Generous, because each wait ends as
/// soon as it is met.
const WAIT: Duration = Duration::from_secs(10);

/// The descriptor limit of this process, lowered so that no new descriptor can be opened, and
/// restored when dropped.
struct NoNewDescriptors {
    previous: libc::rlimit,
}

impl NoNewDescriptors {
    /// Lowers the limit to the lowest descriptor number free right now: every lower one is open,
    /// so the next descriptor the process asks for is refused with `EMFILE`. `open` is any open
    /// descriptor, which the probe duplicates.
    fn hold(open: RawFd) -> Self {
        let mut previous = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `previous` is a valid rlimit for the call to fill.
        let read = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut previous) };
        assert_eq!(read, 0, "the descriptor limit is readable");
        // SAFETY: duplicating an open descriptor has no other effect; the copy is closed below.
        let lowest_free = unsafe { libc::fcntl(open, libc::F_DUPFD_CLOEXEC, 0) };
        assert!(lowest_free >= 0, "a descriptor is free");
        // SAFETY: `lowest_free` is the copy made above, which nothing else uses.
        unsafe { libc::close(lowest_free) };
        let lowered = libc::rlimit {
            rlim_cur: libc::rlim_t::try_from(lowest_free).expect("a descriptor number is positive"),
            rlim_max: previous.rlim_max,
        };
        // SAFETY: `lowered` is a valid rlimit below the hard limit.
        let set = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &lowered) };
        assert_eq!(set, 0, "the descriptor limit can be lowered");
        Self { previous }
    }
}

impl Drop for NoNewDescriptors {
    fn drop(&mut self) {
        // SAFETY: `previous` is the limit read before it was lowered.
        let restored = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &self.previous) };
        assert_eq!(restored, 0, "the descriptor limit can be restored");
    }
}

/// The next failed accept the socket's monitor reports.
async fn next_failed_accept(events: &mut mpsc::Receiver<SocketEvent>) -> ZmqError {
    tokio::time::timeout(WAIT, async {
        loop {
            match events.next().await {
                Some(SocketEvent::AcceptFailed(error)) => return error,
                Some(_) => continue,
                None => panic!("the socket's monitor closed"),
            }
        }
    })
    .await
    .expect("the socket reports the failed accept")
}

/// The endpoint fails to accept `stream`'s connection while no descriptor is free, then accepts
/// it once its retry delay has passed: it sends `stream` its greeting no sooner than `delay` after
/// `connected`, an instant before the connection arrived.
async fn accepted_after_a_failed_accept(
    events: &mut mpsc::Receiver<SocketEvent>,
    held: NoNewDescriptors,
    stream: &mut (impl AsyncRead + Unpin),
    connected: Instant,
    delay: Duration,
) {
    let failure = next_failed_accept(events).await;
    drop(held);
    match &failure {
        ZmqError::Network(error) => assert_eq!(error.raw_os_error(), Some(libc::EMFILE)),
        other => panic!("the accept fails for want of a descriptor, not {other:?}"),
    }
    let mut first = [0u8; 1];
    tokio::time::timeout(WAIT, stream.read_exact(&mut first))
        .await
        .expect("the endpoint accepts the waiting connection again")
        .expect("the connection carries the socket's greeting");
    assert!(
        connected.elapsed() >= delay,
        "the endpoint accepted again after {:?}, before its retry delay of {:?}",
        connected.elapsed(),
        delay
    );
}

/// A PULL socket that waits `delay` after a failed accept, and its monitor.
fn pull_socket(delay: Duration) -> (PullSocket, mpsc::Receiver<SocketEvent>) {
    let mut options = SocketOptions::default();
    options.accept_retry_delay(delay);
    let mut pull = PullSocket::with_options(options);
    let events = pull.monitor();
    (pull, events)
}

#[tokio::test]
async fn a_bound_endpoint_waits_its_retry_delay_after_running_out_of_descriptors() {
    let delay = Duration::from_millis(500);
    let (mut pull, mut events) = pull_socket(delay);

    // TCP: the client's descriptor exists before the limit is lowered, and connecting needs no
    // other.
    let endpoint = pull
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("the TCP endpoint binds");
    let address = match &endpoint {
        Endpoint::Tcp(host, port) => format!("{}:{}", host, port),
        other => panic!("expected a TCP endpoint, bound {}", other),
    };
    let client = tokio::net::TcpSocket::new_v4().expect("a TCP socket");
    let held = NoNewDescriptors::hold(client.as_raw_fd());
    let connected = Instant::now();
    let mut stream = client
        .connect(address.parse().expect("a socket address"))
        .await
        .expect("the connection waits in the listen backlog");
    accepted_after_a_failed_accept(&mut events, held, &mut stream, connected, delay).await;

    // IPC, the same way, on a socket of its own.
    let (mut pull, mut events) = pull_socket(delay);
    let directory = std::env::temp_dir().join(format!(
        "zmq-accept-retry-delay-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    std::fs::create_dir_all(&directory).expect("a directory for the socket");
    let path = directory.join("pull.sock");
    pull.bind(&format!("ipc://{}", path.display()))
        .await
        .expect("the IPC endpoint binds");
    let client = tokio::net::UnixSocket::new_stream().expect("a Unix socket");
    let held = NoNewDescriptors::hold(client.as_raw_fd());
    let connected = Instant::now();
    let mut stream = client
        .connect(&path)
        .await
        .expect("the connection waits in the listen backlog");
    accepted_after_a_failed_accept(&mut events, held, &mut stream, connected, delay).await;

    drop(pull);
    let _ = std::fs::remove_dir_all(&directory);
}
