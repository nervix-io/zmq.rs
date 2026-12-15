use crate::async_rt;
use crate::codec::{FramedIo, Message, PingSkipper, ZmqFramedRead, ZmqFramedWrite};
use crate::fair_queue::QueueInner;
use crate::util::PeerIdentity;
use crate::{
    MultiPeerBackend, SocketBackend, SocketEvent, SocketOptions, SocketType, ZmqError, ZmqResult,
};

use async_trait::async_trait;
use asynchronous_codec::FramedReadParts;
use crossbeam_queue::SegQueue;
use dashmap::DashMap;
use futures_channel::{mpsc, oneshot};
use futures_util::lock::Mutex as AsyncMutex;
use futures_util::{select, FutureExt, SinkExt};
use parking_lot::Mutex;

use std::sync::{Arc, Weak};

pub(crate) struct Peer {
    pub(crate) send_queue: ZmqFramedWrite,
}

/// The writer of one connection of a [`GenericSocketBackend`]. A send clones it out of the peer
/// table and drops the table's guard before it waits for the peer, so that registering or
/// forgetting a peer never waits for a send.
type SharedWriter = Arc<AsyncMutex<ZmqFramedWrite>>;

pub(crate) struct GenericPeer {
    pub(crate) writer: SharedWriter,
    /// Ends the task that watches a connection the socket never reads messages from, once the
    /// socket has forgotten the peer by itself.
    _close_watch: Option<oneshot::Sender<()>>,
}

pub(crate) struct GenericSocketBackend {
    pub(crate) peers: DashMap<PeerIdentity, GenericPeer>,
    fair_queue_inner: Option<Arc<Mutex<QueueInner<ZmqFramedRead, PeerIdentity>>>>,
    pub(crate) round_robin: SegQueue<PeerIdentity>,
    socket_type: SocketType,
    socket_options: SocketOptions,
    pub(crate) socket_monitor: Mutex<Option<mpsc::Sender<SocketEvent>>>,
}

impl GenericSocketBackend {
    pub(crate) fn with_options(
        fair_queue_inner: Option<Arc<Mutex<QueueInner<ZmqFramedRead, PeerIdentity>>>>,
        socket_type: SocketType,
        options: SocketOptions,
    ) -> Self {
        Self {
            peers: DashMap::new(),
            fair_queue_inner,
            round_robin: SegQueue::new(),
            socket_type,
            socket_options: options,
            socket_monitor: Mutex::new(None),
        }
    }

    /// The writer of a peer's connection, cloned out of the peer table so that the caller can
    /// wait on it without holding the table's guard.
    pub(crate) fn writer(&self, peer_id: &PeerIdentity) -> Option<SharedWriter> {
        let peer = self.peers.get(peer_id)?;
        Some(Arc::clone(&peer.writer))
    }

    pub(crate) async fn send_round_robin(&self, message: Message) -> ZmqResult<PeerIdentity> {
        // In normal scenario this will always be only 1 iteration
        // There can be special case when peer has disconnected and his id is still in
        // RR queue This happens because SegQueue don't have an api to delete
        // items from queue. So in such case we'll just pop item and skip it if
        // we don't have a matching peer in peers map
        loop {
            let next_peer_id = match self.round_robin.pop() {
                Some(peer) => peer,
                None => match message {
                    Message::Greeting(_) => panic!("Sending greeting is not supported"),
                    Message::Command(_) => panic!("Sending commands is not supported"),
                    Message::Message(m) => {
                        return Err(ZmqError::ReturnToSender {
                            reason: "Not connected to peers. Unable to send messages",
                            message: m,
                        })
                    }
                },
            };
            let writer = match self.writer(&next_peer_id) {
                Some(writer) => writer,
                None => continue,
            };
            let send_result = writer.lock().await.send(message).await;
            return match send_result {
                Ok(()) => {
                    self.round_robin.push(next_peer_id.clone());
                    Ok(next_peer_id)
                }
                Err(e) => {
                    self.forget_connection(&next_peer_id, &Arc::downgrade(&writer));
                    Err(e.into())
                }
            };
        }
    }

    /// Forgets a peer if `writer` is still its connection's writer, so that a new connection of
    /// a peer with the same identity stays.
    fn forget_connection(&self, peer_id: &PeerIdentity, writer: &Weak<AsyncMutex<ZmqFramedWrite>>) {
        let removed = self.peers.remove_if(peer_id, |_, peer| {
            std::ptr::eq(Arc::as_ptr(&peer.writer), writer.as_ptr())
        });
        if removed.is_some() {
            if let Some(inner) = &self.fair_queue_inner {
                inner.lock().remove(peer_id);
            }
            self.report_disconnected(peer_id);
        }
    }

    /// Reports on the socket's monitor that the socket forgot a peer, as a REP socket does.
    fn report_disconnected(&self, peer_id: &PeerIdentity) {
        if let Some(monitor) = self.socket_monitor.lock().as_mut() {
            let _ = monitor.try_send(SocketEvent::Disconnected(peer_id.clone()));
        }
    }
}

/// Watches a connection the socket never reads messages from until its peer closes it, the
/// connection fails, or the peer sends anything but the PING commands of ZMTP 3.1 heartbeats once
/// its handshake is done, which breaks the protocol of a socket that only sends. The socket then
/// forgets the peer, so that the connection closes and frees its place under the socket's
/// connection limit. Ends without doing so once the socket has forgotten the peer by itself.
async fn watch_for_close(
    backend: Weak<GenericSocketBackend>,
    peer_id: PeerIdentity,
    writer: Weak<AsyncMutex<ZmqFramedWrite>>,
    read_half: ZmqFramedRead,
    forgotten: oneshot::Receiver<()>,
) {
    let FramedReadParts {
        io: mut read_half,
        buffer: sent_after_handshake,
        ..
    } = read_half.into_parts();
    // Bytes the peer sent right after its handshake were read along with it.
    let skipper = PingSkipper::after_handshake(&sent_after_handshake);
    drop(sent_after_handshake);
    let ended = match skipper {
        Ok(skipper) => {
            let mut forgotten = forgotten.fuse();
            select! {
                _ = forgotten => return,
                ended = skipper.skip(&mut read_half).fuse() => ended,
            }
        }
        Err(ended) => ended,
    };
    drop(read_half);
    if let Some(backend) = backend.upgrade() {
        log::debug!("Peer {:?} {}, so the socket forgets it", peer_id, ended);
        backend.forget_connection(&peer_id, &writer);
    }
}

impl SocketBackend for GenericSocketBackend {
    fn socket_type(&self) -> SocketType {
        self.socket_type
    }

    fn socket_options(&self) -> &SocketOptions {
        &self.socket_options
    }

    fn shutdown(&self) {
        self.peers.clear();
    }

    fn monitor(&self) -> &Mutex<Option<mpsc::Sender<SocketEvent>>> {
        &self.socket_monitor
    }
}

#[async_trait]
impl MultiPeerBackend for GenericSocketBackend {
    async fn peer_connected(self: Arc<Self>, peer_id: &PeerIdentity, io: FramedIo) {
        let (recv_queue, send_queue) = io.into_parts();
        let writer = Arc::new(AsyncMutex::new(send_queue));
        match &self.fair_queue_inner {
            Some(inner) => {
                self.peers.insert(
                    peer_id.clone(),
                    GenericPeer {
                        writer,
                        _close_watch: None,
                    },
                );
                self.round_robin.push(peer_id.clone());
                inner.lock().insert(peer_id.clone(), recv_queue);
            }
            None => {
                // Nothing reads this socket's peers' messages, so a task watches each connection
                // for its end.
                let (close_watch, forgotten) = oneshot::channel();
                let watched_writer = Arc::downgrade(&writer);
                self.peers.insert(
                    peer_id.clone(),
                    GenericPeer {
                        writer,
                        _close_watch: Some(close_watch),
                    },
                );
                self.round_robin.push(peer_id.clone());
                async_rt::task::spawn(watch_for_close(
                    Arc::downgrade(&self),
                    peer_id.clone(),
                    watched_writer,
                    recv_queue,
                    forgotten,
                ));
            }
        }
    }

    fn peer_disconnected(&self, peer_id: &PeerIdentity) {
        let removed = self.peers.remove(peer_id);
        match &self.fair_queue_inner {
            None => {}
            Some(inner) => {
                inner.lock().remove(peer_id);
            }
        };
        if removed.is_some() {
            self.report_disconnected(peer_id);
        }
    }
}
