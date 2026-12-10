//! A PULL socket drops a peer that breaks the protocol once its handshake is done, with a command
//! it cannot parse or with any command at all, and keeps serving its other peers.
#![cfg(feature = "tokio-runtime")]

use bytes::{BufMut, Bytes, BytesMut};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use zeromq::prelude::*;
use zeromq::{Endpoint, PullSocket, PushSocket, ZmqMessage};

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

/// A short command frame whose whole body is `body`, whatever it says.
fn command(body: &[u8]) -> BytesMut {
    let mut frame = BytesMut::new();
    frame.put_u8(0b0000_0100);
    frame.put_u8(body.len() as u8);
    frame.extend_from_slice(body);
    frame
}

/// The body of the READY command of a peer whose socket has type `socket_type`.
fn ready_body(socket_type: &str) -> BytesMut {
    let mut body = BytesMut::new();
    body.put_u8(5);
    body.extend_from_slice(b"READY");
    body.put_u8(11);
    body.extend_from_slice(b"Socket-Type");
    body.put_u32(socket_type.len() as u32);
    body.extend_from_slice(socket_type.as_bytes());
    body
}

fn tcp_address(endpoint: &Endpoint) -> String {
    match endpoint {
        Endpoint::Tcp(host, port) => format!("{}:{}", host, port),
        other => panic!("expected a TCP endpoint, bound {}", other),
    }
}

/// Reads what the socket sends until it closes the connection, which it must do within `WAIT`.
async fn closed_by_socket(stream: &mut TcpStream) {
    let mut buffer = [0u8; 1024];
    let closed = tokio::time::timeout(WAIT, async {
        loop {
            match stream.read(&mut buffer).await {
                // The socket's greeting and READY come first.
                Ok(read) if read > 0 => continue,
                Ok(_) | Err(_) => return,
            }
        }
    })
    .await;
    assert!(
        closed.is_ok(),
        "the socket keeps the connection of a peer that broke the protocol"
    );
}

/// A raw peer completes its handshake with a bound PULL socket and then writes `after`: the socket
/// closes that peer's connection, and a well-behaved peer's message still arrives.
async fn assert_drops_the_peer_and_serves_the_others(after: &[u8]) {
    let mut pull = PullSocket::new();
    let endpoint = pull
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("loopback binds");
    let mut hostile = TcpStream::connect(tcp_address(&endpoint))
        .await
        .expect("the bound socket accepts");
    hostile.write_all(&greeting()).await.expect("greeting");
    hostile
        .write_all(&command(&ready_body("PUSH")))
        .await
        .expect("READY");
    hostile.write_all(after).await.expect("the frames after it");

    // A PULL socket decodes its peers' frames only while it is received from.
    let received = tokio::spawn(async move { pull.recv().await });
    closed_by_socket(&mut hostile).await;

    let mut push = PushSocket::new();
    tokio::time::timeout(WAIT, push.connect(&endpoint.to_string()))
        .await
        .expect("a well-behaved peer connects within the wait")
        .expect("a well-behaved peer connects");
    push.send(ZmqMessage::from("kept"))
        .await
        .expect("a well-behaved peer sends");
    let message = tokio::time::timeout(WAIT, received)
        .await
        .expect("the well-behaved peer's message arrives")
        .expect("the receiving task completes")
        .expect("the socket receives a message");
    assert_eq!(message.get(0), Some(&Bytes::from("kept")));
}

#[tokio::test]
async fn a_pull_socket_drops_a_peer_that_sends_a_second_ready() {
    assert_drops_the_peer_and_serves_the_others(&command(&ready_body("PUSH"))).await;
}

#[tokio::test]
async fn a_pull_socket_drops_a_peer_that_sends_an_empty_command() {
    assert_drops_the_peer_and_serves_the_others(&command(&[])).await;
}

#[tokio::test]
async fn a_pull_socket_drops_a_peer_whose_command_overruns_its_frame() {
    let mut body = BytesMut::new();
    body.put_u8(5);
    body.extend_from_slice(b"READY");
    body.put_u8(11);
    body.extend_from_slice(b"Socket-Type");
    // The value claims 200 bytes, and the frame ends four bytes later.
    body.put_u32(200);
    body.extend_from_slice(b"PUSH");
    assert_drops_the_peer_and_serves_the_others(&command(&body)).await;
}
