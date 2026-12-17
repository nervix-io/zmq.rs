#![recursion_limit = "1024"]

mod async_rt;
mod backend;
mod codec;
mod connection_limit;
mod dealer;
mod endpoint;
mod error;
mod fair_queue;
mod message;
mod r#pub;
mod pull;
mod push;
mod rep;
mod req;
mod router;
mod sub;
mod task_handle;
mod transport;
pub mod util;

#[doc(hidden)]
pub mod __async_rt {
    //! DO NOT USE! PRIVATE IMPLEMENTATION, EXPOSED ONLY FOR INTEGRATION TESTS.
    pub use super::async_rt::*;
}

pub use crate::dealer::*;
pub use crate::endpoint::{Endpoint, Host, Transport, TryIntoEndpoint};
pub use crate::error::{ZmqError, ZmqResult};
pub use crate::message::*;
pub use crate::pull::*;
pub use crate::push::*;
pub use crate::r#pub::*;
pub use crate::rep::*;
pub use crate::req::*;
pub use crate::router::*;
pub use crate::sub::*;

use crate::codec::*;
use crate::connection_limit::ConnectionLimit;
use crate::transport::{AcceptStopHandle, Admission};
use util::PeerIdentity;

use async_trait::async_trait;
use futures_channel::mpsc;
use futures_util::{select, FutureExt};
use parking_lot::Mutex;

use std::collections::HashMap;
use std::convert::TryFrom;
use std::fmt::{Debug, Display};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

const COMPATIBILITY_MATRIX: [u8; 121] = [
    // PAIR, PUB, SUB, REQ, REP, DEALER, ROUTER, PULL, PUSH, XPUB, XSUB
    1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, // PAIR
    0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, // PUB
    0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, // SUB
    0, 0, 0, 0, 1, 0, 1, 0, 0, 0, 0, // REQ
    0, 0, 0, 1, 0, 1, 0, 0, 0, 0, 0, // REP
    0, 0, 0, 0, 1, 1, 1, 0, 0, 0, 0, // DEALER
    0, 0, 0, 1, 0, 1, 1, 0, 0, 0, 0, // ROUTER
    0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, // PULL
    0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, // PUSH
    0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, // XPUB
    0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, // XSUB
];

#[allow(clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(usize)]
pub enum SocketType {
    PAIR = 0,
    PUB = 1,
    SUB = 2,
    REQ = 3,
    REP = 4,
    DEALER = 5,
    ROUTER = 6,
    PULL = 7,
    PUSH = 8,
    XPUB = 9,
    XSUB = 10,
    STREAM = 11,
}

impl SocketType {
    pub const fn as_str(&self) -> &'static str {
        match self {
            SocketType::PAIR => "PAIR",
            SocketType::PUB => "PUB",
            SocketType::SUB => "SUB",
            SocketType::REQ => "REQ",
            SocketType::REP => "REP",
            SocketType::DEALER => "DEALER",
            SocketType::ROUTER => "ROUTER",
            SocketType::PULL => "PULL",
            SocketType::PUSH => "PUSH",
            SocketType::XPUB => "XPUB",
            SocketType::XSUB => "XSUB",
            SocketType::STREAM => "STREAM",
        }
    }

    /// Checks if two sockets are compatible with each other
    /// ```
    /// use zeromq::SocketType;
    /// assert!(SocketType::PUB.compatible(SocketType::SUB));
    /// assert!(SocketType::REQ.compatible(SocketType::REP));
    /// assert!(SocketType::DEALER.compatible(SocketType::ROUTER));
    /// assert!(!SocketType::PUB.compatible(SocketType::REP));
    /// ```
    pub fn compatible(&self, other: SocketType) -> bool {
        let row_index = *self as usize;
        let col_index = other as usize;
        COMPATIBILITY_MATRIX[row_index * 11 + col_index] != 0
    }
}

impl FromStr for SocketType {
    type Err = ZmqError;

    #[inline]
    fn from_str(s: &str) -> Result<Self, ZmqError> {
        Self::try_from(s.as_bytes())
    }
}

impl TryFrom<&[u8]> for SocketType {
    type Error = ZmqError;

    fn try_from(s: &[u8]) -> Result<Self, ZmqError> {
        Ok(match s {
            b"PAIR" => SocketType::PAIR,
            b"PUB" => SocketType::PUB,
            b"SUB" => SocketType::SUB,
            b"REQ" => SocketType::REQ,
            b"REP" => SocketType::REP,
            b"DEALER" => SocketType::DEALER,
            b"ROUTER" => SocketType::ROUTER,
            b"PULL" => SocketType::PULL,
            b"PUSH" => SocketType::PUSH,
            b"XPUB" => SocketType::XPUB,
            b"XSUB" => SocketType::XSUB,
            b"STREAM" => SocketType::STREAM,
            _ => return Err(ZmqError::Other("Unknown socket type")),
        })
    }
}

impl Display for SocketType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug)]
pub enum SocketEvent {
    Connected(Endpoint, PeerIdentity),
    ConnectDelayed,
    ConnectRetried,
    Listening(Endpoint),
    Accepted(Endpoint, PeerIdentity),
    AcceptFailed(ZmqError),
    /// A peer at this endpoint connected while the socket held its maximum of connections (see
    /// [`SocketOptions::max_connections`]), so the socket closed the connection at once.
    AcceptRefused(Endpoint),
    Closed,
    CloseFailed,
    Disconnected(PeerIdentity),
}

pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a bound endpoint waits after an accept fails for a reason of its own, unless
/// [`SocketOptions::accept_retry_delay`] sets it: the back-off upstream's accept loops use.
pub const DEFAULT_ACCEPT_RETRY_DELAY: Duration = Duration::from_secs(1);

pub struct SocketOptions {
    pub(crate) peer_id: Option<PeerIdentity>,
    pub(crate) handshake_timeout: Option<Duration>,
    pub(crate) accept_retry_delay: Duration,
    pub(crate) max_message_size: Option<usize>,
    pub(crate) connection_limit: Option<Arc<ConnectionLimit>>,
    pub(crate) send_high_water_mark: usize,
}

impl Default for SocketOptions {
    fn default() -> Self {
        Self {
            peer_id: None,
            handshake_timeout: Some(DEFAULT_HANDSHAKE_TIMEOUT),
            accept_retry_delay: DEFAULT_ACCEPT_RETRY_DELAY,
            max_message_size: None,
            connection_limit: None,
            send_high_water_mark: DEFAULT_SEND_HIGH_WATER_MARK,
        }
    }
}

impl SocketOptions {
    /// What each frame counts towards [`Self::max_message_size`] beyond its own bytes: the handle
    /// a decoded message keeps for every frame.
    pub const FRAME_OVERHEAD: usize = std::mem::size_of::<bytes::Bytes>();

    pub fn peer_identity(&mut self, peer_id: PeerIdentity) -> &mut Self {
        self.peer_id = Some(peer_id);
        self
    }

    /// Limits the size of every message a peer sends to this socket, as libzmq's
    /// `ZMQ_MAXMSGSIZE` does.
    ///
    /// A message counts the bytes of all of its frames and [`Self::FRAME_OVERHEAD`] for each
    /// frame, so a peer cannot grow a message without bound by sending empty frames. A command
    /// frame, the `READY` of the opening handshake included, counts the same way on its own. The
    /// decoder checks the length a peer announces for a frame before it reserves any room for the
    /// frame. A frame that would take its message past `size` fails the peer's connection with
    /// `CodecError::MessageTooLarge`: a socket drops that peer and keeps serving the others, and a
    /// handshake that fails this way fails the `connect` that started it.
    ///
    /// Without this option a message has no limit.
    pub fn max_message_size(&mut self, size: usize) -> &mut Self {
        self.max_message_size = Some(size);
        self
    }

    /// Limits how many connections the socket holds from the peers it accepts on its bound
    /// endpoints. One count covers every endpoint the socket binds.
    ///
    /// A connection counts from the moment the socket accepts it, its handshake included, until
    /// the connection is closed. A connection accepted while the socket already holds `limit`
    /// connections is closed at once, before any byte is exchanged: the socket logs it at debug
    /// level and reports [`SocketEvent::AcceptRefused`] on its monitor. Its peer sees the
    /// connection end and may connect again later. A limit of `0` refuses every connection.
    ///
    /// A peer that disconnects frees its place as soon as the socket notices that the
    /// connection ended: PULL, DEALER, ROUTER, REP and SUB sockets notice it while they are
    /// received from, a PUB socket while it reads its subscribers' subscriptions, and a PUSH
    /// socket, which never reads its peers' messages, watches every connection for its end. A
    /// REQ socket notices it when a request to that peer fails.
    ///
    /// The watch of a PUSH socket skips the PING commands of ZMTP 3.1 heartbeats, which libzmq
    /// sends once `ZMQ_HEARTBEAT_IVL` is set, and drops a peer that sends anything else once its
    /// handshake is done. The socket does not answer a PING, so a peer whose heartbeat timeout
    /// passes without a message from the socket closes the connection.
    ///
    /// Connections the socket makes itself with [`Socket::connect`] do not count.
    ///
    /// Without this option the socket accepts any number of connections.
    pub fn max_connections(&mut self, limit: usize) -> &mut Self {
        self.connection_limit = Some(Arc::new(ConnectionLimit::new(limit)));
        self
    }

    /// Sets how many bytes of messages a connection holds, not yet written, before a send to it
    /// waits for the connection to take them, and before a PUB socket drops a message for that
    /// subscriber. A connection holds a message's own bytes until it has written them, without
    /// copying them, and counts each frame's bytes and header.
    ///
    /// A send to a connection holding fewer bytes is queued whatever its size. A mark of `1`
    /// queues a message only for a connection that holds none.
    ///
    /// Without this option the mark is 128 KiB.
    pub fn send_high_water_mark(&mut self, bytes: usize) -> &mut Self {
        self.send_high_water_mark = bytes;
        self
    }

    /// Sets the maximum time accepted peers may take to complete the ZMTP greeting and READY
    /// exchange. The default is 30 seconds.
    ///
    /// The time counts from the moment the socket accepts a connection on one of its bound
    /// endpoints. A peer that has not completed its handshake by then has its connection closed,
    /// which frees its place under [`Self::max_connections`], and the socket reports
    /// [`SocketEvent::AcceptFailed`] with [`ZmqError::HandshakeTimeout`] on its monitor.
    /// Connections the socket makes itself with [`Socket::connect`] are not bounded by it.
    pub fn handshake_timeout(&mut self, timeout: Duration) -> &mut Self {
        self.handshake_timeout = Some(timeout);
        self
    }

    /// Allows accepted peers to take an unlimited amount of time to complete
    /// the ZMTP handshake.
    pub fn no_handshake_timeout(&mut self) -> &mut Self {
        self.handshake_timeout = None;
        self
    }

    /// Sets how long a bound endpoint waits before it accepts again after an accept failed for a
    /// reason of its own, such as the process running out of file descriptors. The default is
    /// [`DEFAULT_ACCEPT_RETRY_DELAY`], 1 second.
    ///
    /// An accept that failed because of the arriving connection alone (its peer aborted, reset or
    /// refused it before the accept took it, or a signal interrupted the call) is retried at once:
    /// it says nothing about the next connection, and waiting would only hold back the peers
    /// behind it. Either way the socket reports [`SocketEvent::AcceptFailed`] on its monitor, and
    /// an endpoint that is unbound while it waits stops at once.
    pub fn accept_retry_delay(&mut self, delay: Duration) -> &mut Self {
        self.accept_retry_delay = delay;
        self
    }
}

#[async_trait]
pub trait MultiPeerBackend: SocketBackend {
    /// This should not be public..
    /// Find a better way of doing this

    async fn peer_connected(self: Arc<Self>, peer_id: &PeerIdentity, io: FramedIo);
    fn peer_disconnected(&self, peer_id: &PeerIdentity);
}

pub trait SocketBackend: Send + Sync {
    fn socket_type(&self) -> SocketType;
    fn socket_options(&self) -> &SocketOptions;
    fn shutdown(&self);
    fn monitor(&self) -> &Mutex<Option<mpsc::Sender<SocketEvent>>>;
}

#[async_trait]
pub trait SocketRecv {
    async fn recv(&mut self) -> ZmqResult<ZmqMessage>;
}

#[async_trait]
pub trait SocketSend {
    async fn send(&mut self, message: ZmqMessage) -> ZmqResult<()>;
}

/// Marker trait that express the fact that only certain types of sockets might be used
/// in [proxy] function as a capture parameter
pub trait CaptureSocket: SocketSend {}

#[async_trait]
pub trait Socket: Sized + Send {
    fn new() -> Self {
        Self::with_options(SocketOptions::default())
    }

    fn with_options(options: SocketOptions) -> Self;

    fn backend(&self) -> Arc<dyn MultiPeerBackend>;

    /// Binds to the endpoint and starts a coroutine to accept new connections
    /// on it.
    ///
    /// Returns the endpoint resolved to the exact bound location if applicable
    /// (port # resolved, for example).
    async fn bind(&mut self, endpoint: &str) -> ZmqResult<Endpoint> {
        let endpoint = TryIntoEndpoint::try_into(endpoint)?;

        let cloned_backend = self.backend();
        let cback = move |result| {
            let cloned_backend = cloned_backend.clone();
            async move {
                let result = match result {
                    Ok((socket, endpoint)) => {
                        match util::peer_connected(socket, cloned_backend.clone()).await {
                            Ok(peer_id) => Ok((endpoint, peer_id)),
                            Err(ZmqError::HandshakeTimeout(timeout)) => {
                                log::debug!(
                                    "Closed the connection of {}: its handshake did not complete within {:?}",
                                    endpoint,
                                    timeout
                                );
                                Err(ZmqError::HandshakeTimeout(timeout))
                            }
                            Err(e) => Err(e),
                        }
                    }
                    Err(e) => Err(e),
                };
                match result {
                    Ok((endpoint, peer_id)) => {
                        if let Some(monitor) = cloned_backend.monitor().lock().as_mut() {
                            let _ = monitor.try_send(SocketEvent::Accepted(endpoint, peer_id));
                        }
                    }
                    Err(e) => {
                        if let Some(monitor) = cloned_backend.monitor().lock().as_mut() {
                            let _ = monitor.try_send(SocketEvent::AcceptFailed(e));
                        }
                    }
                }
            }
        };

        let refused_backend = self.backend();
        let admission = Admission {
            limit: self.backend().socket_options().connection_limit.clone(),
            retry_delay: self.backend().socket_options().accept_retry_delay,
            refused: move |remote: Endpoint, max_connections: usize| {
                log::debug!(
                    "Closed the connection of {} at once: the socket already holds its maximum of {} connections",
                    remote,
                    max_connections
                );
                if let Some(monitor) = refused_backend.monitor().lock().as_mut() {
                    let _ = monitor.try_send(SocketEvent::AcceptRefused(remote));
                }
            },
        };
        let (endpoint, stop_handle) = transport::begin_accept(endpoint, admission, cback).await?;

        if let Some(monitor) = self.backend().monitor().lock().as_mut() {
            let _ = monitor.try_send(SocketEvent::Listening(endpoint.clone()));
        }

        self.binds().insert(endpoint.clone(), stop_handle);
        Ok(endpoint)
    }

    fn binds(&mut self) -> &mut HashMap<Endpoint, AcceptStopHandle>;

    /// Unbinds the endpoint, blocking until the associated endpoint is no
    /// longer in use
    ///
    /// # Errors
    /// May give a `ZmqError::NoSuchBind` if `endpoint` isn't bound. May also
    /// give any other zmq errors encountered when attempting to disconnect
    async fn unbind(&mut self, endpoint: Endpoint) -> ZmqResult<()> {
        let stop_handle = self.binds().remove(&endpoint);
        let stop_handle = stop_handle.ok_or(ZmqError::NoSuchBind(endpoint))?;
        stop_handle.0.shutdown().await
    }

    /// Unbinds all bound endpoints, blocking until finished.
    async fn unbind_all(&mut self) -> Vec<ZmqError> {
        let mut errs = Vec::new();
        let endpoints: Vec<_> = self
            .binds()
            .iter()
            .map(|(endpoint, _)| endpoint.clone())
            .collect();
        for endpoint in endpoints {
            if let Err(err) = self.unbind(endpoint).await {
                errs.push(err);
            }
        }
        errs
    }

    /// Connects to the given endpoint.
    async fn connect(&mut self, endpoint: &str) -> ZmqResult<()> {
        let backend = self.backend();
        let endpoint = TryIntoEndpoint::try_into(endpoint)?;

        let result = match util::connect_forever(endpoint).await {
            Ok((mut socket, endpoint)) => {
                match util::peer_handshake(&mut socket, backend.clone()).await {
                    Ok(peer_id) => {
                        backend.peer_connected(&peer_id, socket).await;
                        Ok((endpoint, peer_id))
                    }
                    Err(e) => Err(e),
                }
            }
            Err(e) => Err(e),
        };
        match result {
            Ok((endpoint, peer_id)) => {
                if let Some(monitor) = self.backend().monitor().lock().as_mut() {
                    let _ = monitor.try_send(SocketEvent::Connected(endpoint, peer_id));
                }
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// Creates and setups new socket monitor
    ///
    /// Subsequent calls to this method each create a new monitor channel.
    /// Sender side of previous one is dropped.
    fn monitor(&mut self) -> mpsc::Receiver<SocketEvent>;

    // TODO: async fn connections(&self) -> ?

    /// Disconnects from the given endpoint, blocking until finished.
    ///
    /// # Errors
    /// May give a `ZmqError::NoSuchConnection` if `endpoint` isn't connected.
    /// May also give any other zmq errors encountered when attempting to
    /// disconnect.
    // TODO: async fn disconnect(&mut self, endpoint: impl TryIntoEndpoint + 'async_trait) ->
    // ZmqResult<()>;

    /// Disconnects all connecttions, blocking until finished.
    // TODO: async fn disconnect_all(&mut self) -> ZmqResult<()>;

    /// Closes the socket, blocking until all associated binds are closed.
    /// This is equivalent to `drop()`, but with the benefit of blocking until
    /// resources are released, and getting any underlying errors.
    ///
    /// Returns any encountered errors.
    // TODO: Call disconnect_all() when added
    async fn close(mut self) -> Vec<ZmqError> {
        // self.disconnect_all().await?;
        self.unbind_all().await
    }
}

pub async fn proxy<Frontend: SocketSend + SocketRecv, Backend: SocketSend + SocketRecv>(
    mut frontend: Frontend,
    mut backend: Backend,
    mut capture: Option<Box<dyn CaptureSocket>>,
) -> ZmqResult<()> {
    loop {
        select! {
            frontend_mess = frontend.recv().fuse() => {
                match frontend_mess {
                    Ok(message) => {
                        if let Some(capture) = &mut capture {
                            capture.send(message.clone()).await?;
                        }
                        backend.send(message).await?;
                    }
                    Err(_) => {
                        todo!()
                    }
                }
            },
            backend_mess = backend.recv().fuse() => {
                match backend_mess {
                    Ok(message) => {
                        if let Some(capture) = &mut capture {
                            capture.send(message.clone()).await?;
                        }
                        frontend.send(message).await?;
                    }
                    Err(_) => {
                        todo!()
                    }
                }
            }
        };
    }
}

pub mod prelude {
    //! Re-exports important traits. Consider glob-importing.

    pub use crate::{Socket, SocketRecv, SocketSend, TryIntoEndpoint};
}
