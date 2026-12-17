//! A peer that a socket accepted on one of its bound endpoints has `handshake_timeout` to complete
//! its ZMTP greeting and READY exchange. A peer that has not closes its connection at the deadline,
//! which frees its place under `max_connections`, and the socket reports the failed accept. A
//! connection the socket makes itself is not bounded by it.

use futures_util::StreamExt;
use std::time::{Duration, Instant};
use zeromq::__async_rt as async_rt;
use zeromq::prelude::*;
use zeromq::{Endpoint, PullSocket, PushSocket, SocketEvent, SocketOptions, ZmqError, ZmqMessage};

#[cfg(feature = "tokio-runtime")]
mod raw {
    pub use tokio::io::AsyncReadExt;
    #[cfg(unix)]
    pub use tokio::net::UnixStream;
    pub use tokio::net::{TcpListener, TcpStream};
}

#[cfg(any(feature = "async-std-runtime", feature = "async-dispatcher-runtime"))]
mod raw {
    pub use async_std::net::{TcpListener, TcpStream};
    #[cfg(unix)]
    pub use async_std::os::unix::net::UnixStream;
    pub use futures_util::AsyncReadExt;
}

/// How long a test waits for something that must happen. Generous, because each wait ends as soon
/// as it is met.
const WAIT: Duration = Duration::from_secs(10);

/// The length of a ZMTP 3.0 greeting, which a socket sends to a peer it accepts before it reads
/// anything from the peer.
const GREETING_LENGTH: usize = 64;

fn with_handshake_timeout(timeout: Duration) -> SocketOptions {
    let mut options = SocketOptions::default();
    options.handshake_timeout(timeout);
    options
}

fn tcp_address(endpoint: &Endpoint) -> String {
    match endpoint {
        Endpoint::Tcp(host, port) => format!("{}:{}", host, port),
        other => panic!("expected a TCP endpoint, bound {}", other),
    }
}

/// Reads the socket's greeting, then nothing, until the socket closes the connection, which it
/// must do within `WAIT`.
async fn closed_after_the_greeting(stream: &mut (impl raw::AsyncReadExt + Unpin)) {
    let mut greeting = [0u8; GREETING_LENGTH];
    async_rt::task::timeout(WAIT, stream.read_exact(&mut greeting))
        .await
        .expect("the socket sends its greeting")
        .expect("the connection carries the greeting");
    let mut byte = [0u8; 1];
    let read = async_rt::task::timeout(WAIT, stream.read(&mut byte))
        .await
        .expect("the socket closes the connection of a peer that never greets");
    match read {
        Ok(read) => assert_eq!(read, 0, "the socket sends nothing after its greeting"),
        Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset),
    }
}

/// The next failed accept the socket's monitor reports.
async fn next_failed_accept(events: &mut futures_channel::mpsc::Receiver<SocketEvent>) -> ZmqError {
    async_rt::task::timeout(WAIT, async {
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

#[async_rt::test]
async fn an_accepted_tcp_peer_that_never_greets_is_closed_at_its_handshake_timeout() {
    let handshake_timeout = Duration::from_millis(200);
    let mut pull = PullSocket::with_options(with_handshake_timeout(handshake_timeout));
    let mut events = pull.monitor();
    let endpoint = pull
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("the endpoint binds");

    let started = Instant::now();
    let mut silent = raw::TcpStream::connect(tcp_address(&endpoint))
        .await
        .expect("the socket accepts the connection");
    closed_after_the_greeting(&mut silent).await;
    assert!(
        started.elapsed() >= handshake_timeout,
        "the socket closed the connection after {:?}, before its handshake timeout of {:?}",
        started.elapsed(),
        handshake_timeout
    );

    let error = next_failed_accept(&mut events).await;
    assert!(
        matches!(error, ZmqError::HandshakeTimeout(timeout) if timeout == handshake_timeout),
        "{error:?}"
    );
}

#[cfg(unix)]
#[async_rt::test]
async fn an_accepted_ipc_peer_that_never_greets_is_closed_at_its_handshake_timeout() {
    let directory = std::env::temp_dir().join(format!(
        "zmq-handshake-timeout-{}-{}",
        std::process::id(),
        rand::random::<u64>()
    ));
    std::fs::create_dir_all(&directory).expect("a directory for the socket");
    let path = directory.join("pull.sock");
    let handshake_timeout = Duration::from_millis(200);
    let mut pull = PullSocket::with_options(with_handshake_timeout(handshake_timeout));
    let mut events = pull.monitor();
    pull.bind(&format!("ipc://{}", path.display()))
        .await
        .expect("the IPC endpoint binds");

    let started = Instant::now();
    let mut silent = raw::UnixStream::connect(&path)
        .await
        .expect("the socket accepts the connection");
    closed_after_the_greeting(&mut silent).await;
    assert!(
        started.elapsed() >= handshake_timeout,
        "the socket closed the connection after {:?}, before its handshake timeout of {:?}",
        started.elapsed(),
        handshake_timeout
    );

    let error = next_failed_accept(&mut events).await;
    assert!(
        matches!(error, ZmqError::HandshakeTimeout(timeout) if timeout == handshake_timeout),
        "{error:?}"
    );
    drop(pull);
    let _ = std::fs::remove_dir_all(&directory);
}

#[async_rt::test]
async fn a_peer_that_never_greets_gives_its_connection_place_back_at_its_handshake_timeout() {
    let handshake_timeout = Duration::from_millis(300);
    let mut options = with_handshake_timeout(handshake_timeout);
    options.max_connections(1);
    let mut pull = PullSocket::with_options(options);
    let endpoint = pull
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("the endpoint binds");

    // The silent peer takes the socket's one place until its handshake times out. Nothing else
    // runs meanwhile: async-dispatcher's test dispatcher restarts a timer whenever a task wakes.
    let mut silent = raw::TcpStream::connect(tcp_address(&endpoint))
        .await
        .expect("the socket accepts the connection");
    closed_after_the_greeting(&mut silent).await;

    // A real peer connects, trying again by itself as a ZeroMQ peer does should it arrive before
    // the place is given back, and delivers.
    let mut push = async_rt::task::timeout(WAIT, async {
        loop {
            let mut push = PushSocket::new();
            if push.connect(&endpoint.to_string()).await.is_ok() {
                return push;
            }
            async_rt::task::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the silent peer's place is free once its handshake timed out");
    push.send(ZmqMessage::from("delivered"))
        .await
        .expect("the real peer sends");
    let message = async_rt::task::timeout(WAIT, pull.recv())
        .await
        .expect("the message arrives")
        .expect("the socket receives");
    assert_eq!(
        message.get(0).map(|frame| frame.to_vec()),
        Some(b"delivered".to_vec())
    );
}

#[async_rt::test]
async fn a_socket_that_connects_waits_for_its_peer_beyond_the_handshake_timeout() {
    let listener = raw::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a listener binds");
    let address = listener
        .local_addr()
        .expect("a bound listener has an address");
    // The peer accepts the connection and never answers.
    let held = async_rt::task::spawn(async move {
        let accepted = listener.accept().await;
        async_rt::task::sleep(WAIT).await;
        drop(accepted);
    });

    let mut push = PushSocket::with_options(with_handshake_timeout(Duration::from_millis(50)));
    let connect = async_rt::task::timeout(
        Duration::from_millis(500),
        push.connect(&format!("tcp://{}", address)),
    )
    .await;
    assert!(
        connect.is_err(),
        "a connect is bounded by its caller, not by the handshake timeout of accepted peers: {:?}",
        connect.map(|connected| connected.is_ok())
    );
    drop(push);
    drop(held);
}
