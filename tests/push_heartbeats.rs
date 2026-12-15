//! A PUSH socket keeps a peer that sends the PING commands of ZMTP 3.1 heartbeats
//! (https://rfc.zeromq.org/spec/37/), as libzmq does once `ZMQ_HEARTBEAT_IVL` is set, and drops a
//! peer that sends anything else once its handshake is done.
#![cfg(feature = "tokio-runtime")]

use bytes::{BufMut, Bytes, BytesMut};
use futures_channel::mpsc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use zeromq::prelude::*;
use zeromq::{Endpoint, PushSocket, SocketEvent, ZmqMessage};

const WAIT: Duration = Duration::from_secs(10);

/// How long a test lets the socket act on what its peer sent before it checks that the socket
/// still holds the peer. A socket that drops the peer does so as soon as the bytes arrive.
const SETTLE: Duration = Duration::from_millis(300);

/// The ZMTP 3.0 greeting of a peer using the NULL mechanism.
fn greeting() -> [u8; 64] {
    let mut greeting = [0u8; 64];
    greeting[0] = 0xff;
    greeting[9] = 0x7f;
    greeting[10] = 3;
    greeting[12..16].copy_from_slice(b"NULL");
    greeting
}

/// A command frame with a 1-byte length and the body `body`, whatever it says.
fn command(body: &[u8]) -> BytesMut {
    let mut frame = BytesMut::new();
    frame.put_u8(0b0000_0100);
    frame.put_u8(body.len() as u8);
    frame.extend_from_slice(body);
    frame
}

/// A command frame with an 8-byte length and the body `body`.
fn long_command(body: &[u8]) -> BytesMut {
    let mut frame = BytesMut::new();
    frame.put_u8(0b0000_0110);
    frame.put_u64(body.len() as u64);
    frame.extend_from_slice(body);
    frame
}

/// The body of a command named `name` that carries `data` after its name.
fn command_body(name: &str, data: &[u8]) -> BytesMut {
    let mut body = BytesMut::new();
    body.put_u8(name.len() as u8);
    body.extend_from_slice(name.as_bytes());
    body.extend_from_slice(data);
    body
}

/// The body of a PING command with a TTL in tenths of a second and a context.
fn ping_body(ttl: u16, context: &[u8]) -> BytesMut {
    let mut data = BytesMut::new();
    data.put_u16(ttl);
    data.extend_from_slice(context);
    command_body("PING", &data)
}

/// A PING command frame with a 1-byte length, as libzmq sends it: a TTL and no context.
fn ping(ttl: u16, context: &[u8]) -> BytesMut {
    command(&ping_body(ttl, context))
}

/// The READY command of a peer whose socket has type `socket_type`.
fn ready(socket_type: &str) -> BytesMut {
    let mut properties = BytesMut::new();
    properties.put_u8(11);
    properties.extend_from_slice(b"Socket-Type");
    properties.put_u32(socket_type.len() as u32);
    properties.extend_from_slice(socket_type.as_bytes());
    command(&command_body("READY", &properties))
}

fn tcp_address(endpoint: &Endpoint) -> String {
    match endpoint {
        Endpoint::Tcp(host, port) => format!("{}:{}", host, port),
        other => panic!("expected a TCP endpoint, bound {}", other),
    }
}

/// Reads the socket's greeting and READY.
async fn read_socket_handshake(stream: &mut (impl AsyncRead + Unpin)) {
    let mut socket_greeting = [0u8; 64];
    stream
        .read_exact(&mut socket_greeting)
        .await
        .expect("the socket's greeting");
    // The socket's READY: a short command frame whose second byte is the body's length.
    let mut header = [0u8; 2];
    stream
        .read_exact(&mut header)
        .await
        .expect("the socket's READY header");
    let mut body = vec![0u8; usize::from(header[1])];
    stream
        .read_exact(&mut body)
        .await
        .expect("the socket's READY");
}

/// Completes the handshake of a raw PULL peer: sends its greeting and READY, then `after`, in one
/// write, and reads the socket's greeting and READY.
async fn handshake_then(stream: &mut (impl AsyncRead + AsyncWrite + Unpin), after: &[u8]) {
    let mut bytes = BytesMut::new();
    bytes.extend_from_slice(&greeting());
    bytes.extend_from_slice(&ready("PULL"));
    bytes.extend_from_slice(after);
    stream
        .write_all(&bytes)
        .await
        .expect("the peer's handshake");
    read_socket_handshake(stream).await;
}

/// Reads one single-frame message the socket sent, which must arrive within `WAIT`.
async fn received(stream: &mut (impl AsyncRead + Unpin)) -> Bytes {
    tokio::time::timeout(WAIT, async {
        let mut header = [0u8; 2];
        stream
            .read_exact(&mut header)
            .await
            .expect("the socket keeps the connection open and sends a message");
        assert_eq!(header[0], 0, "a single-frame message with a 1-byte length");
        let mut body = vec![0u8; usize::from(header[1])];
        stream
            .read_exact(&mut body)
            .await
            .expect("the message's body");
        Bytes::from(body)
    })
    .await
    .expect("the message arrives")
}

/// Reads until the socket closes the connection, which it must do within `WAIT`.
async fn closed_by_socket(stream: &mut (impl AsyncRead + Unpin)) {
    let mut buffer = [0u8; 1024];
    let closed = tokio::time::timeout(WAIT, async {
        loop {
            match stream.read(&mut buffer).await {
                Ok(read) if read > 0 => continue,
                Ok(_) | Err(_) => return,
            }
        }
    })
    .await;
    assert!(closed.is_ok(), "the socket keeps the connection open");
}

/// Sends a message to the socket's one peer after letting the socket act on what the peer sent,
/// and checks that the peer receives it.
async fn still_delivers(push: &mut PushSocket, peer: &mut TcpStream, text: &'static str) {
    tokio::time::sleep(SETTLE).await;
    push.send(ZmqMessage::from(text))
        .await
        .expect("the socket still holds its peer");
    assert_eq!(received(peer).await, Bytes::from_static(text.as_bytes()));
}

/// Checks that the socket has reported no peer it forgot.
fn forgot_no_peer(events: &mut mpsc::Receiver<SocketEvent>) {
    while let Ok(event) = events.try_recv() {
        assert!(
            !matches!(event, SocketEvent::Disconnected(_)),
            "the socket forgot its peer"
        );
    }
}

/// A PUSH socket bound on loopback, its monitor and a raw peer connected to it.
async fn bound_push_and_peer() -> (PushSocket, mpsc::Receiver<SocketEvent>, TcpStream) {
    let mut push = PushSocket::new();
    let events = push.monitor();
    let endpoint = push
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("loopback binds");
    let peer = TcpStream::connect(tcp_address(&endpoint))
        .await
        .expect("the socket accepts");
    (push, events, peer)
}

#[tokio::test]
async fn a_push_socket_keeps_a_peer_that_sends_pings() {
    let (mut push, mut events, mut peer) = bound_push_and_peer().await;
    handshake_then(&mut peer, &[]).await;

    // libzmq's PING: a TTL and no context.
    peer.write_all(&ping(10, &[])).await.expect("a PING");
    still_delivers(&mut push, &mut peer, "after a PING").await;

    // The longest context ZMTP 3.1 allows, and a PING with an 8-byte length.
    peer.write_all(&ping(0, &[7u8; 16]))
        .await
        .expect("a PING with the longest context");
    peer.write_all(&long_command(&ping_body(0, b"context")))
        .await
        .expect("a PING with an 8-byte length");
    still_delivers(&mut push, &mut peer, "after two more PINGs").await;

    // A PING that arrives in parts.
    let split = ping(600, b"split");
    for part in [&split[..1], &split[1..2], &split[2..6], &split[6..]] {
        peer.write_all(part).await.expect("a part of a PING");
        peer.flush().await.expect("the part leaves");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    still_delivers(&mut push, &mut peer, "after a PING in parts").await;

    forgot_no_peer(&mut events);
}

#[tokio::test]
async fn a_push_socket_keeps_a_peer_whose_pings_arrive_with_its_handshake() {
    let (mut push, mut events, mut peer) = bound_push_and_peer().await;
    let mut pings = BytesMut::new();
    pings.extend_from_slice(&ping(10, &[]));
    pings.extend_from_slice(&ping(10, b"second"));
    // The start of a third PING, whose rest comes later.
    let third = ping(10, b"third");
    pings.extend_from_slice(&third[..4]);
    handshake_then(&mut peer, &pings).await;

    still_delivers(&mut push, &mut peer, "after the PINGs of the handshake").await;
    peer.write_all(&third[4..])
        .await
        .expect("the rest of a PING");
    still_delivers(&mut push, &mut peer, "after the rest of a PING").await;

    forgot_no_peer(&mut events);
}

#[tokio::test]
async fn a_push_socket_drops_a_peer_that_sends_a_message_after_pings() {
    let (mut push, _events, mut peer) = bound_push_and_peer().await;
    handshake_then(&mut peer, &ping(10, &[])).await;

    // An empty message: a PULL peer never sends one to its PUSH socket.
    peer.write_all(&[0, 0]).await.expect("the peer sends");

    closed_by_socket(&mut peer).await;
    push.send(ZmqMessage::from("unsent"))
        .await
        .expect_err("the socket has no peer left");
}

#[tokio::test]
async fn a_push_socket_drops_a_peer_that_sends_another_command() {
    for other in [
        // A PONG answers a PING, which a PUSH socket never sends.
        command(&command_body("PONG", b"context")),
        command(&command_body("READY", &[])),
        // A name that only starts like PING.
        command(&command_body("PINGS", &[0, 10])),
    ] {
        let (_push, _events, mut peer) = bound_push_and_peer().await;
        handshake_then(&mut peer, &ping(10, &[])).await;

        peer.write_all(&other).await.expect("the peer sends");

        closed_by_socket(&mut peer).await;
    }
}

#[tokio::test]
async fn a_push_socket_drops_a_peer_whose_ping_breaks_zmtp_3_1() {
    let mut more = ping(10, &[]);
    more[0] |= 0b0000_0001;
    let mut reserved = ping(10, &[]);
    reserved[0] |= 0b1000_0000;
    for broken in [
        // A context longer than 16 bytes.
        ping(10, &[7u8; 17]),
        // No TTL, and half of one.
        command(&command_body("PING", &[])),
        command(&command_body("PING", &[0])),
        // A command frame that says more frames follow, and one with a reserved flag.
        more,
        reserved,
    ] {
        let (_push, _events, mut peer) = bound_push_and_peer().await;
        handshake_then(&mut peer, &[]).await;

        peer.write_all(&broken).await.expect("the peer sends");

        closed_by_socket(&mut peer).await;
    }
}

/// A socket decides from a frame's header that it is not a PING command, so it never waits for,
/// or holds, the frame's body.
#[tokio::test]
async fn a_push_socket_drops_a_peer_that_announces_a_large_frame_without_waiting_for_its_body() {
    let mut message = BytesMut::new();
    message.put_u8(0b0000_0010);
    message.put_u64(1 << 40);
    let mut long_command = BytesMut::new();
    long_command.put_u8(0b0000_0110);
    long_command.put_u64(1 << 20);
    for header in [message, long_command] {
        let (_push, _events, mut peer) = bound_push_and_peer().await;
        handshake_then(&mut peer, &[]).await;

        peer.write_all(&header).await.expect("the peer sends");

        closed_by_socket(&mut peer).await;
    }
}
