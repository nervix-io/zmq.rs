//! A bound socket holds at most its `max_connections`: it closes a connection beyond them at once
//! and keeps serving its peers, and a peer that disconnects frees its place.
#![cfg(feature = "tokio-runtime")]

use bytes::Bytes;
use futures_channel::mpsc;
use futures_util::StreamExt;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::net::TcpStream;
use zeromq::prelude::*;
use zeromq::{Endpoint, PullSocket, PushSocket, SocketEvent, SocketOptions, ZmqMessage};

const WAIT: Duration = Duration::from_secs(10);

fn limited_to(max_connections: usize) -> SocketOptions {
    let mut options = SocketOptions::default();
    options.max_connections(max_connections);
    options
}

fn tcp_address(endpoint: &Endpoint) -> String {
    match endpoint {
        Endpoint::Tcp(host, port) => format!("{}:{}", host, port),
        other => panic!("expected a TCP endpoint, bound {}", other),
    }
}

/// Reads until the socket closes the connection, which it must do within `WAIT`, and returns
/// how many bytes the socket sent before.
async fn bytes_until_closed(stream: &mut (impl AsyncRead + Unpin)) -> usize {
    let mut buffer = [0u8; 1024];
    let mut received = 0;
    let closed = tokio::time::timeout(WAIT, async {
        loop {
            match stream.read(&mut buffer).await {
                Ok(read) if read > 0 => received += read,
                Ok(_) | Err(_) => return,
            }
        }
    })
    .await;
    assert!(closed.is_ok(), "the socket keeps the connection open");
    received
}

/// The next event a socket's monitor reports, other than the socket's own listening.
async fn next_event(events: &mut mpsc::Receiver<SocketEvent>) -> SocketEvent {
    loop {
        let event = tokio::time::timeout(WAIT, events.next())
            .await
            .expect("the socket reports an event")
            .expect("the socket's monitor stays open");
        if !matches!(event, SocketEvent::Listening(_)) {
            return event;
        }
    }
}

/// Connects a new PUSH peer to `endpoint`, trying again while the socket refuses it, as a ZeroMQ
/// peer reconnects by itself.
async fn connected_push(endpoint: &Endpoint) -> PushSocket {
    tokio::time::timeout(WAIT, async {
        loop {
            let mut push = PushSocket::new();
            if push.connect(&endpoint.to_string()).await.is_ok() {
                return push;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the socket admits the peer once it has room")
}

/// Connects a new PULL peer to `endpoint`, trying again while the socket refuses it.
async fn connected_pull(endpoint: &Endpoint) -> PullSocket {
    tokio::time::timeout(WAIT, async {
        loop {
            let mut pull = PullSocket::new();
            if pull.connect(&endpoint.to_string()).await.is_ok() {
                return pull;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the socket admits the peer once it has room")
}

async fn received(pull: &mut PullSocket) -> Bytes {
    let message = tokio::time::timeout(WAIT, pull.recv())
        .await
        .expect("a message arrives")
        .expect("the socket receives a message");
    message.get(0).expect("the message has a frame").clone()
}

#[tokio::test]
async fn a_bound_pull_socket_closes_a_connection_beyond_its_limit_and_keeps_its_peers() {
    let mut pull = PullSocket::with_options(limited_to(2));
    let mut events = pull.monitor();
    let endpoint = pull
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("loopback binds");
    let mut first = PushSocket::new();
    first
        .connect(&endpoint.to_string())
        .await
        .expect("the first peer connects");
    let mut second = PushSocket::new();
    second
        .connect(&endpoint.to_string())
        .await
        .expect("the second peer connects");
    assert!(matches!(
        next_event(&mut events).await,
        SocketEvent::Accepted(..)
    ));
    assert!(matches!(
        next_event(&mut events).await,
        SocketEvent::Accepted(..)
    ));

    let mut extra = TcpStream::connect(tcp_address(&endpoint))
        .await
        .expect("the listener accepts the extra connection");
    let extra_address = Endpoint::from_tcp_addr(extra.local_addr().expect("a local address"));

    assert_eq!(
        bytes_until_closed(&mut extra).await,
        0,
        "the socket sent its greeting to a connection beyond its limit"
    );
    match next_event(&mut events).await {
        SocketEvent::AcceptRefused(remote) => assert_eq!(remote, extra_address),
        other => panic!(
            "expected the extra connection to be refused, got {:?}",
            other
        ),
    }
    first
        .send(ZmqMessage::from("first"))
        .await
        .expect("the first peer sends");
    second
        .send(ZmqMessage::from("second"))
        .await
        .expect("the second peer sends");
    let mut messages = vec![received(&mut pull).await, received(&mut pull).await];
    messages.sort();
    assert_eq!(messages, vec![Bytes::from("first"), Bytes::from("second")]);
}

#[tokio::test]
async fn a_bound_pull_socket_admits_a_new_peer_once_one_disconnects() {
    let mut pull = PullSocket::with_options(limited_to(1));
    let endpoint = pull
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("loopback binds");
    let mut first = PushSocket::new();
    first
        .connect(&endpoint.to_string())
        .await
        .expect("the first peer connects");
    first
        .send(ZmqMessage::from("first"))
        .await
        .expect("the first peer sends");
    assert_eq!(received(&mut pull).await, Bytes::from("first"));
    drop(first);

    // The socket notices the first peer's end while it receives.
    let receiving = tokio::spawn(async move {
        let message = received(&mut pull).await;
        (pull, message)
    });
    let mut second = connected_push(&endpoint).await;
    second
        .send(ZmqMessage::from("second"))
        .await
        .expect("the second peer sends");
    let (_pull, message) = tokio::time::timeout(WAIT, receiving)
        .await
        .expect("the second peer's message arrives")
        .expect("the receiving task completes");
    assert_eq!(message, Bytes::from("second"));
}

#[tokio::test]
async fn a_bound_push_socket_closes_a_connection_beyond_its_limit_and_keeps_its_peer() {
    let mut push = PushSocket::with_options(limited_to(1));
    let mut events = push.monitor();
    let endpoint = push
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("loopback binds");
    let mut pull = PullSocket::new();
    pull.connect(&endpoint.to_string())
        .await
        .expect("the first peer connects");
    assert!(matches!(
        next_event(&mut events).await,
        SocketEvent::Accepted(..)
    ));

    let mut extra = TcpStream::connect(tcp_address(&endpoint))
        .await
        .expect("the listener accepts the extra connection");

    assert_eq!(bytes_until_closed(&mut extra).await, 0);
    assert!(matches!(
        next_event(&mut events).await,
        SocketEvent::AcceptRefused(_)
    ));
    push.send(ZmqMessage::from("kept"))
        .await
        .expect("the socket sends to its peer");
    assert_eq!(received(&mut pull).await, Bytes::from("kept"));
}

/// Waits until the socket has registered a peer it accepted, past any refusals.
async fn accepted(events: &mut mpsc::Receiver<SocketEvent>) {
    loop {
        match next_event(events).await {
            SocketEvent::Accepted(..) => return,
            SocketEvent::AcceptRefused(_) | SocketEvent::Disconnected(_) => continue,
            other => panic!("expected the socket to accept a peer, got {:?}", other),
        }
    }
}

#[tokio::test]
async fn a_bound_push_socket_admits_a_new_peer_once_one_disconnects_without_a_send() {
    let mut push = PushSocket::with_options(limited_to(1));
    let mut events = push.monitor();
    let endpoint = push
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("loopback binds");
    let first = connected_pull(&endpoint).await;
    accepted(&mut events).await;
    drop(first);

    let mut second = connected_pull(&endpoint).await;
    accepted(&mut events).await;

    push.send(ZmqMessage::from("second"))
        .await
        .expect("the socket sends to its new peer");
    assert_eq!(received(&mut second).await, Bytes::from("second"));
}

#[tokio::test]
async fn one_limit_counts_the_connections_of_every_bound_endpoint() {
    let mut pull = PullSocket::with_options(limited_to(1));
    let first_endpoint = pull
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("loopback binds");
    let second_endpoint = pull
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("loopback binds a second endpoint");
    let mut first = PushSocket::new();
    first
        .connect(&first_endpoint.to_string())
        .await
        .expect("the first peer connects");

    let mut extra = TcpStream::connect(tcp_address(&second_endpoint))
        .await
        .expect("the second listener accepts");

    assert_eq!(bytes_until_closed(&mut extra).await, 0);
    first
        .send(ZmqMessage::from("first"))
        .await
        .expect("the first peer sends");
    assert_eq!(received(&mut pull).await, Bytes::from("first"));
}

#[tokio::test]
async fn a_socket_connects_whatever_its_limit() {
    let mut pull = PullSocket::new();
    let endpoint = pull
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("loopback binds");
    let mut push = PushSocket::with_options(limited_to(0));

    push.connect(&endpoint.to_string())
        .await
        .expect("a socket's own connection does not count");

    push.send(ZmqMessage::from("sent"))
        .await
        .expect("the socket sends");
    assert_eq!(received(&mut pull).await, Bytes::from("sent"));
}

#[cfg(unix)]
#[tokio::test]
async fn a_bound_pull_socket_closes_an_ipc_connection_beyond_its_limit() {
    let directory = std::env::temp_dir().join(format!(
        "zmq-max-connections-{}-{}",
        std::process::id(),
        rand_suffix()
    ));
    std::fs::create_dir_all(&directory).expect("a directory for the socket");
    let path = directory.join("pull.sock");
    let mut pull = PullSocket::with_options(limited_to(1));
    let endpoint = pull
        .bind(&format!("ipc://{}", path.display()))
        .await
        .expect("the IPC endpoint binds");
    let mut first = PushSocket::new();
    first
        .connect(&endpoint.to_string())
        .await
        .expect("the first peer connects");

    let mut extra = tokio::net::UnixStream::connect(&path)
        .await
        .expect("the listener accepts the extra connection");

    assert_eq!(bytes_until_closed(&mut extra).await, 0);
    first
        .send(ZmqMessage::from("first"))
        .await
        .expect("the first peer sends");
    assert_eq!(received(&mut pull).await, Bytes::from("first"));
    drop(pull);
    let _ = std::fs::remove_dir_all(&directory);
}

#[cfg(unix)]
fn rand_suffix() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("the clock is after 1970")
        .as_nanos()
}
