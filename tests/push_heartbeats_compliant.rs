//! A PUSH socket keeps a libzmq PULL peer that sends heartbeats connected while it sends to it,
//! whether the socket binds or connects. libzmq sends a PING command at every heartbeat interval
//! once `ZMQ_HEARTBEAT_IVL` is set, and closes the connection only when nothing arrives within
//! its heartbeat timeout after a PING.

#[cfg(test)]
mod test {
    use std::time::Duration;
    use zeromq::__async_rt as async_rt;
    use zeromq::prelude::*;
    use zeromq::{PushSocket, SocketEvent, ZmqError, ZmqMessage};

    const WAIT: Duration = Duration::from_secs(10);
    /// libzmq's heartbeat interval: the peer sends a PING this often.
    const HEARTBEAT_IVL_MS: i32 = 50;
    /// libzmq's heartbeat timeout, long enough that the peer never times out while the test runs,
    /// even on a busy host, so that only the socket can end the connection.
    const HEARTBEAT_TIMEOUT_MS: i32 = 30_000;
    const RECORDS: u32 = 100;
    /// The pause between records: five of them make a heartbeat interval.
    const RECORD_PAUSE: Duration = Duration::from_millis(10);
    /// How many record pauses make a pause without records that spans ten heartbeat intervals.
    ///
    /// The pause is made of short sleeps because the dispatcher that async-dispatcher's test
    /// macro installs starts a timer's whole wait again whenever a task wakes, so a sleep longer
    /// than the heartbeat interval would never end while the peer's PINGs keep waking the socket.
    const IDLE_PAUSES: u32 = 50;

    /// A libzmq PULL socket that sends heartbeats, and a monitor of its connections.
    struct TheirPull {
        pull: zmq2::Socket,
        monitor: zmq2::Socket,
    }

    impl TheirPull {
        fn new(ctx: &zmq2::Context, monitor_endpoint: &str) -> Self {
            let pull = ctx.socket(zmq2::PULL).expect("a PULL socket");
            pull.set_heartbeat_ivl(HEARTBEAT_IVL_MS)
                .expect("the heartbeat interval");
            pull.set_heartbeat_timeout(HEARTBEAT_TIMEOUT_MS)
                .expect("the heartbeat timeout");
            pull.set_rcvtimeo(WAIT.as_millis() as i32)
                .expect("the receive timeout");
            pull.monitor(monitor_endpoint, zmq2::SocketEvent::ALL.to_raw().into())
                .expect("the monitor");
            let monitor = ctx.socket(zmq2::PAIR).expect("a PAIR socket");
            monitor
                .connect(monitor_endpoint)
                .expect("the monitor connects");
            Self { pull, monitor }
        }

        /// Receives `count` records on a thread of its own, and returns them in their order.
        fn receive(
            pull: zmq2::Socket,
            count: u32,
        ) -> std::thread::JoinHandle<(Vec<u32>, zmq2::Socket)> {
            std::thread::spawn(move || {
                let mut received = Vec::new();
                while received.len() < count as usize {
                    match pull.recv_string(0) {
                        Ok(Ok(text)) => received.push(text.parse().expect("a record's number")),
                        _ => break,
                    }
                }
                (received, pull)
            })
        }
    }

    /// How many connections the peer completed and lost, as its monitor reported them.
    #[derive(Debug, Default, PartialEq, Eq)]
    struct Connections {
        handshakes: u32,
        disconnects: u32,
    }

    impl Connections {
        fn reported_by(monitor: &zmq2::Socket) -> Self {
            let mut connections = Self::default();
            while let Ok(parts) = monitor.recv_multipart(zmq2::DONTWAIT) {
                let event = u16::from_le_bytes([parts[0][0], parts[0][1]]);
                match zmq2::SocketEvent::from_raw(event) {
                    zmq2::SocketEvent::HANDSHAKE_SUCCEEDED => connections.handshakes += 1,
                    zmq2::SocketEvent::DISCONNECTED => connections.disconnects += 1,
                    _ => {}
                }
            }
            connections
        }
    }

    /// Sends the first record once the socket holds its peer.
    async fn send_first(push: &mut PushSocket) {
        async_rt::task::timeout(WAIT, async {
            loop {
                match push.send(ZmqMessage::from(0.to_string())).await {
                    Ok(()) => return,
                    Err(ZmqError::ReturnToSender { .. }) => {
                        async_rt::task::sleep(Duration::from_millis(5)).await
                    }
                    Err(other) => panic!("the first send failed: {}", other),
                }
            }
        })
        .await
        .expect("the peer connects");
    }

    /// Sends the records after the first, with a pause between them, and then one more after a
    /// pause without records. Every send finds the peer the first record found.
    async fn send_the_rest(push: &mut PushSocket) {
        for record in 1..RECORDS - 1 {
            async_rt::task::sleep(RECORD_PAUSE).await;
            push.send(ZmqMessage::from(record.to_string()))
                .await
                .expect("the socket still holds its peer");
        }
        for _ in 0..IDLE_PAUSES {
            async_rt::task::sleep(RECORD_PAUSE).await;
        }
        push.send(ZmqMessage::from((RECORDS - 1).to_string()))
            .await
            .expect("the socket still holds its peer after a pause");
    }

    /// Checks that the socket has reported no peer it forgot.
    fn forgot_no_peer(events: &mut futures_channel::mpsc::Receiver<SocketEvent>) {
        while let Ok(event) = events.try_recv() {
            assert!(
                !matches!(event, SocketEvent::Disconnected(_)),
                "the socket forgot its peer"
            );
        }
    }

    #[async_rt::test]
    async fn our_bound_push_keeps_their_pull_that_sends_heartbeats() {
        let ctx = zmq2::Context::new();
        let mut push = PushSocket::new();
        let mut events = push.monitor();
        let endpoint = push
            .bind("tcp://127.0.0.1:0")
            .await
            .expect("loopback binds");
        let their = TheirPull::new(&ctx, "inproc://their-bound-push-monitor");
        their
            .pull
            .connect(&endpoint.to_string())
            .expect("their PULL connects");
        let receiver = TheirPull::receive(their.pull, RECORDS);

        send_first(&mut push).await;
        send_the_rest(&mut push).await;

        let (received, _pull) = receiver.join().expect("the receiver ends");
        assert_eq!(received, (0..RECORDS).collect::<Vec<_>>());
        assert_eq!(
            Connections::reported_by(&their.monitor),
            Connections {
                handshakes: 1,
                disconnects: 0
            }
        );
        forgot_no_peer(&mut events);
    }

    #[async_rt::test]
    async fn our_connecting_push_keeps_their_bound_pull_that_sends_heartbeats() {
        let ctx = zmq2::Context::new();
        let their = TheirPull::new(&ctx, "inproc://their-connecting-push-monitor");
        their
            .pull
            .bind("tcp://127.0.0.1:*")
            .expect("their PULL binds");
        let endpoint = their
            .pull
            .get_last_endpoint()
            .expect("the bound endpoint")
            .expect("a UTF-8 endpoint");
        let mut push = PushSocket::new();
        let mut events = push.monitor();
        push.connect(&endpoint).await.expect("our PUSH connects");
        let receiver = TheirPull::receive(their.pull, RECORDS);

        send_first(&mut push).await;
        send_the_rest(&mut push).await;

        let (received, _pull) = receiver.join().expect("the receiver ends");
        assert_eq!(received, (0..RECORDS).collect::<Vec<_>>());
        assert_eq!(
            Connections::reported_by(&their.monitor),
            Connections {
                handshakes: 1,
                disconnects: 0
            }
        );
        forgot_no_peer(&mut events);
    }
}
