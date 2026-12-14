//! A socket sends a message from the message's own bytes: it allocates nothing as large as the
//! message to send it, and holds nothing of it once the send is done.
#![cfg(feature = "tokio-runtime")]

use bytes::{BufMut, BytesMut};
use futures_util::StreamExt;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use zeromq::prelude::*;
use zeromq::{Endpoint, PushSocket, SocketEvent, ZmqMessage};

/// Records the largest single allocation since it was last reset, and the bytes allocated now.
struct MeasuringAllocator;

static LARGEST: AtomicUsize = AtomicUsize::new(0);
static ALLOCATED: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for MeasuringAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LARGEST.fetch_max(layout.size(), Ordering::Relaxed);
        ALLOCATED.fetch_add(layout.size(), Ordering::Relaxed);
        System.alloc(layout)
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        LARGEST.fetch_max(layout.size(), Ordering::Relaxed);
        ALLOCATED.fetch_add(layout.size(), Ordering::Relaxed);
        System.alloc_zeroed(layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        LARGEST.fetch_max(new_size, Ordering::Relaxed);
        ALLOCATED.fetch_add(new_size, Ordering::Relaxed);
        ALLOCATED.fetch_sub(layout.size(), Ordering::Relaxed);
        System.realloc(ptr, layout, new_size)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        ALLOCATED.fetch_sub(layout.size(), Ordering::Relaxed);
        System.dealloc(ptr, layout)
    }
}

#[global_allocator]
static ALLOCATOR: MeasuringAllocator = MeasuringAllocator;

const MESSAGE: usize = 4 * 1024 * 1024;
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

/// The READY command of a PULL peer.
fn ready() -> BytesMut {
    let mut body = BytesMut::new();
    body.put_u8(5);
    body.extend_from_slice(b"READY");
    body.put_u8(11);
    body.extend_from_slice(b"Socket-Type");
    body.put_u32(4);
    body.extend_from_slice(b"PULL");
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

#[tokio::test(flavor = "current_thread")]
async fn a_push_socket_sends_a_large_message_without_copying_it() {
    let mut push = PushSocket::new();
    let mut events = push.monitor();
    let endpoint = push
        .bind("tcp://127.0.0.1:0")
        .await
        .expect("loopback binds");
    let mut peer = TcpStream::connect(tcp_address(&endpoint))
        .await
        .expect("the socket accepts");
    peer.write_all(&greeting()).await.expect("greeting");
    peer.write_all(&ready()).await.expect("READY");
    loop {
        let event = tokio::time::timeout(WAIT, events.next())
            .await
            .expect("the socket reports the peer")
            .expect("the monitor stays open");
        if matches!(event, SocketEvent::Accepted(..)) {
            break;
        }
    }
    // The peer reads everything into a small buffer: the socket's greeting and READY, then the
    // message's 9-byte frame header and its body.
    let reader = tokio::spawn(async move {
        let mut buffer = vec![0u8; 16 * 1024];
        let mut received = 0usize;
        loop {
            match peer.read(&mut buffer).await {
                Ok(0) | Err(_) => return received,
                Ok(read) => received += read,
            }
        }
    });
    let message = ZmqMessage::from(vec![1u8; MESSAGE]);
    let allocated_with_the_message = ALLOCATED.load(Ordering::Relaxed);
    LARGEST.store(0, Ordering::Relaxed);

    tokio::time::timeout(WAIT, push.send(message))
        .await
        .expect("the send completes")
        .expect("the socket sends the message");

    let largest = LARGEST.load(Ordering::Relaxed);
    let allocated_after = ALLOCATED.load(Ordering::Relaxed);
    assert!(
        largest < MESSAGE / 2,
        "sending a {} byte message allocated {} bytes at once",
        MESSAGE,
        largest
    );
    assert!(
        allocated_after + MESSAGE / 2 < allocated_with_the_message,
        "the socket still holds memory the size of the message: {} bytes allocated with the \
         message, {} after its send",
        allocated_with_the_message,
        allocated_after
    );
    drop(push);
    let received = tokio::time::timeout(WAIT, reader)
        .await
        .expect("the peer reads to the end")
        .expect("the reading task completes");
    // The socket's greeting (64 bytes) and READY, then the message's frame.
    assert!(received >= MESSAGE + 9 + 64);
}
