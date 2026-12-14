//! A socket closes the connection of a peer that went away, so that the connection does not stay
//! open with only its writing half: a PULL socket once its peer ends the connection, and a PUSH
//! socket, which never reads its peers' messages, without waiting for a send.
#![cfg(feature = "tokio-runtime")]

use bytes::{BufMut, BytesMut};
use futures_util::StreamExt;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use zeromq::prelude::*;
use zeromq::{Endpoint, PullSocket, PushSocket, SocketEvent, ZmqError, ZmqMessage};

const WAIT: Duration = Duration::from_secs(10);

/// The ZMTP 3.0 greeting of a peer using the NULL mechanism.
fn greeting() -> [u8; 64] {
    let mut greeting = [0u8; 64];
    greeting[0] = 0xff;
    greeting[9] = 0x7f;
    greeting[10] = 3;
    greeting[12..16].copy_from_slice(b"NULL");
    greeting
}

/// The READY command of a peer whose socket has type `socket_type`.
fn ready(socket_type: &str) -> BytesMut {
    let mut body = BytesMut::new();
    body.put_u8(5);
    body.extend_from_slice(b"READY");
    body.put_u8(11);
    body.extend_from_slice(b"Socket-Type");
    body.put_u32(socket_type.len() as u32);
    body.extend_from_slice(socket_type.as_bytes());
    let mut frame = BytesMut::new();
    frame.put_u8(0b0000_0100);
    frame.put_u8(body.len() as u8);
    frame.extend_from_slice(&body);
    frame
}

fn tcp_address(endpoint: &Endpoint) -> String {
    match endpoint {
        Endpoint::Tcp(host, port) => format!("{}:{}", host, port),
        other => panic!("expected a TCP endpoint, bound {}", other),
    }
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

/// Completes the handshake of a raw peer of type `socket_type`: sends its greeting and READY,
/// and reads the socket's greeting and READY.
async fn handshake(stream: &mut (impl AsyncRead + AsyncWrite + Unpin), socket_type: &str) {
    stream.write_all(&greeting()).await.expect("greeting");
    stream.write_all(&ready(socket_type)).await.expect("READY");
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

#[tokio::test]
async fn a_bound_pull_socket_closes_the_connection_of_a_peer_that_disconnected() {
    let mut pull = PullSocket::new();
    let endpoint = pull
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("loopback binds");
    let mut peer = TcpStream::connect(tcp_address(&endpoint))
        .await
        .expect("the socket accepts");
    handshake(&mut peer, "PUSH").await;
    // A PULL socket reads its peers only while it is received from.
    let _receiving = tokio::spawn(async move { pull.recv().await });

    peer.shutdown().await.expect("the peer ends its side");

    closed_by_socket(&mut peer).await;
}

#[tokio::test]
async fn a_bound_push_socket_closes_the_connection_of_a_peer_that_disconnected_without_a_send() {
    let mut push = PushSocket::new();
    let endpoint = push
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("loopback binds");
    let mut peer = TcpStream::connect(tcp_address(&endpoint))
        .await
        .expect("the socket accepts");
    handshake(&mut peer, "PULL").await;

    peer.shutdown().await.expect("the peer ends its side");

    closed_by_socket(&mut peer).await;
}

#[tokio::test]
async fn a_bound_push_socket_drops_a_peer_that_sends_after_its_handshake() {
    let mut push = PushSocket::new();
    let endpoint = push
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("loopback binds");
    let mut peer = TcpStream::connect(tcp_address(&endpoint))
        .await
        .expect("the socket accepts");
    handshake(&mut peer, "PULL").await;

    // An empty message: a PULL peer never sends one to its PUSH socket.
    peer.write_all(&[0, 0]).await.expect("the peer sends");

    closed_by_socket(&mut peer).await;
    let error = push
        .send(ZmqMessage::from("unsent"))
        .await
        .expect_err("the socket has no peer left");
    assert!(matches!(error, ZmqError::ReturnToSender { .. }));
}

/// A socket that forgets a peer whose connection ended reports it on its monitor, so that its
/// user can tell, for example, that a connecting socket has lost the one peer it connected to.
#[tokio::test]
async fn a_socket_reports_a_peer_it_forgot_on_its_monitor() {
    let mut push = PushSocket::new();
    let endpoint = push
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("loopback binds");
    let mut pull = PullSocket::new();
    let mut events = pull.monitor();
    pull.connect(&endpoint.to_string())
        .await
        .expect("the PULL socket connects");
    // A PULL socket reads its peer, and notices its end, only while it is received from.
    let _receiving = tokio::spawn(async move { pull.recv().await });

    drop(push);

    let disconnected = tokio::time::timeout(WAIT, async {
        loop {
            match events.next().await {
                Some(SocketEvent::Disconnected(_)) => return,
                Some(_) => continue,
                None => panic!("the socket's monitor closed"),
            }
        }
    })
    .await;
    assert!(
        disconnected.is_ok(),
        "the socket forgot its peer without reporting it"
    );
}
