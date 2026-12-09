//! A socket with a maximum message size drops a peer that announces a larger frame before it
//! reserves anything for it, and keeps serving its other peers.
#![cfg(feature = "tokio-runtime")]

use bytes::{BufMut, Bytes, BytesMut};
use futures_util::StreamExt;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use zeromq::prelude::*;
use zeromq::{Endpoint, PullSocket, PushSocket, SocketEvent, SocketOptions, ZmqError, ZmqMessage};

const LIMIT: usize = 1024;
/// A length no machine can reserve: a socket that reserved it would abort the process.
const TERABYTE: u64 = 1 << 40;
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

/// The header of a long frame that announces `announced` bytes and sends none of them.
fn long_header(command: bool, announced: u64) -> BytesMut {
    let mut header = BytesMut::new();
    header.put_u8(if command { 0b0000_0110 } else { 0b0000_0010 });
    header.put_u64(announced);
    header
}

fn limited_options() -> SocketOptions {
    let mut options = SocketOptions::default();
    options.max_message_size(LIMIT);
    options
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
        "the socket keeps the connection of a peer that announced too much"
    );
}

#[tokio::test]
async fn a_pull_socket_drops_a_peer_announcing_too_much_and_serves_its_other_peers() {
    let mut pull = PullSocket::with_options(limited_options());
    let endpoint = pull
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("loopback binds");
    let mut hostile = TcpStream::connect(tcp_address(&endpoint))
        .await
        .expect("the bound socket accepts");
    hostile.write_all(&greeting()).await.expect("greeting");
    hostile.write_all(&ready("PUSH")).await.expect("READY");
    hostile
        .write_all(&long_header(false, TERABYTE))
        .await
        .expect("frame header");

    // A PULL socket decodes its peers' frames only while it is received from.
    let received = tokio::spawn(async move { pull.recv().await });
    closed_by_socket(&mut hostile).await;

    let mut push = PushSocket::new();
    push.connect(&endpoint.to_string())
        .await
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
async fn a_pull_socket_admits_a_message_at_the_limit() {
    let mut pull = PullSocket::with_options(limited_options());
    let endpoint = pull
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("loopback binds");
    let mut push = PushSocket::new();
    push.connect(&endpoint.to_string())
        .await
        .expect("a well-behaved peer connects");
    let largest = vec![9u8; LIMIT - SocketOptions::FRAME_OVERHEAD];

    push.send(ZmqMessage::from(largest.clone()))
        .await
        .expect("a well-behaved peer sends");
    let message = tokio::time::timeout(WAIT, pull.recv())
        .await
        .expect("a message at the limit arrives")
        .expect("the socket receives a message");

    assert_eq!(message.get(0), Some(&Bytes::from(largest)));
}

/// The next event a socket's monitor reports, other than the socket's own listening.
async fn next_event(events: &mut futures_channel::mpsc::Receiver<SocketEvent>) -> SocketEvent {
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

#[tokio::test]
async fn a_bound_push_socket_drops_a_peer_whose_handshake_announces_too_much() {
    let mut push = PushSocket::with_options(limited_options());
    let mut events = push.monitor();
    let endpoint = push
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("loopback binds");
    let mut hostile = TcpStream::connect(tcp_address(&endpoint))
        .await
        .expect("the bound socket accepts");
    hostile.write_all(&greeting()).await.expect("greeting");
    hostile
        .write_all(&long_header(true, TERABYTE))
        .await
        .expect("READY header");

    closed_by_socket(&mut hostile).await;
    match next_event(&mut events).await {
        SocketEvent::AcceptFailed(ZmqError::Codec(error)) => {
            assert!(error
                .to_string()
                .contains("exceeds the maximum message size"))
        }
        other => panic!("expected the hostile handshake's refusal, got {:?}", other),
    }

    let mut pull = PullSocket::new();
    pull.connect(&endpoint.to_string())
        .await
        .expect("a well-behaved peer connects");
    // The PULL side finishes its handshake first; wait until the PUSH side has its peer too.
    match next_event(&mut events).await {
        SocketEvent::Accepted(_, _) => {}
        other => panic!(
            "expected the well-behaved peer's acceptance, got {:?}",
            other
        ),
    }
    push.send(ZmqMessage::from("kept"))
        .await
        .expect("the socket sends to its well-behaved peer");
    let message = tokio::time::timeout(WAIT, pull.recv())
        .await
        .expect("the message reaches the well-behaved peer")
        .expect("the peer receives a message");
    assert_eq!(message.get(0), Some(&Bytes::from("kept")));
}

#[tokio::test]
async fn a_connect_fails_when_the_peer_handshake_announces_too_much() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback binds");
    let address = listener
        .local_addr()
        .expect("a bound listener has an address");
    let hostile = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("the socket connects");
        stream.write_all(&greeting()).await.expect("greeting");
        stream
            .write_all(&long_header(true, TERABYTE))
            .await
            .expect("READY header");
        // Keep the connection open: the socket must refuse the frame, not wait for its bytes.
        let mut rest = Vec::new();
        let _ = stream.read_to_end(&mut rest).await;
    });

    let mut push = PushSocket::with_options(limited_options());
    let refused = tokio::time::timeout(WAIT, push.connect(&format!("tcp://{}", address)))
        .await
        .expect("the connect fails rather than waiting for the frame");

    match refused {
        Err(ZmqError::Codec(error)) => assert_eq!(
            error.to_string(),
            format!(
                "a message of at least {} bytes exceeds the maximum message size of {} bytes",
                TERABYTE + SocketOptions::FRAME_OVERHEAD as u64,
                LIMIT
            )
        ),
        other => panic!("expected the codec's refusal, got {:?}", other),
    }
    hostile
        .await
        .expect("the hostile peer sees its connection closed");
}
