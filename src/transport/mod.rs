#[cfg(all(feature = "ipc-transport", target_family = "unix"))]
mod ipc;
#[cfg(feature = "tcp-transport")]
mod tcp;

use crate::codec::FramedIo;
use crate::connection_limit::{ConnectionLimit, ConnectionSlot};
use crate::endpoint::Endpoint;
use crate::task_handle::TaskHandle;
use crate::ZmqResult;

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

const ACCEPT_ERROR_BACKOFF: std::time::Duration = std::time::Duration::from_secs(1);

macro_rules! do_if_enabled {
    ($feature:literal, $body:expr) => {{
        #[cfg(feature = $feature)]
        {
            $body
        }

        #[cfg(not(feature = $feature))]
        panic!("feature \"{}\" is not enabled", $feature)
    }};
}

/// Connectes to the given endpoint
///
/// # Panics
/// Panics if the requested endpoint uses a transport type that isn't enabled
pub(crate) async fn connect(endpoint: &Endpoint) -> ZmqResult<(FramedIo, Endpoint)> {
    match endpoint {
        Endpoint::Tcp(_host, _port) => {
            do_if_enabled!("tcp-transport", tcp::connect(_host, *_port).await)
        }
        Endpoint::Ipc(_path) => {
            #[cfg(all(feature = "ipc-transport", target_family = "unix"))]
            {
                if let Some(path) = _path {
                    ipc::connect(path).await
                } else {
                    Err(crate::error::ZmqError::Socket(
                        "Cannot connect to an unnamed ipc socket",
                    ))
                }
            }
            #[cfg(not(all(feature = "ipc-transport", target_family = "unix")))]
            panic!("IPC transport is not available on this platform")
        }
    }
}

pub struct AcceptStopHandle(pub(crate) TaskHandle<()>);

/// How a bound endpoint admits the connections it accepts: the socket's limit, if it has one,
/// and what to do with a connection beyond it.
pub(crate) struct Admission<R> {
    pub(crate) limit: Option<Arc<ConnectionLimit>>,
    /// Told the remote endpoint of a connection that was closed at once because the socket
    /// already held its maximum, and that maximum.
    pub(crate) refused: R,
}

/// What a bound endpoint does with a connection it has just accepted.
pub(crate) enum Admitted {
    /// The connection proceeds to its handshake, holding its slot, if the socket has a limit,
    /// for as long as it lives.
    Connection(Option<ConnectionSlot>),
    /// The socket already holds its maximum: the connection is closed at once, before any byte
    /// is exchanged.
    Refused { max_connections: usize },
}

impl<R> Admission<R>
where
    R: Fn(Endpoint, usize),
{
    pub(crate) fn admit(&self) -> Admitted {
        match &self.limit {
            None => Admitted::Connection(None),
            Some(limit) => match limit.try_acquire() {
                Some(slot) => Admitted::Connection(Some(slot)),
                None => Admitted::Refused {
                    max_connections: limit.max(),
                },
            },
        }
    }
}

/// Spawns an async task that listens for connections at the provided endpoint.
///
/// `cback` will be invoked when a connection is accepted. If the result was
/// `Ok`, it will receive a tuple containing the framed raw socket, along with
/// the endpoint of the remote connection accepted. A connection beyond the
/// socket's limit never reaches `cback`: it is closed at once and reported to
/// the admission's `refused`.
///
/// Returns a ZmqResult, which when Ok is a tuple of the resolved bound
/// endpoint, as well as a channel to stop the async accept task
///
/// # Panics
/// Panics if the requested endpoint uses a transport type that isn't enabled
pub(crate) async fn begin_accept<T, R>(
    endpoint: Endpoint,
    admission: Admission<R>,
    cback: impl Fn(ZmqResult<(FramedIo, Endpoint)>) -> T + Send + 'static,
) -> ZmqResult<(Endpoint, AcceptStopHandle)>
where
    T: std::future::Future<Output = ()> + Send + 'static,
    R: Fn(Endpoint, usize) + Send + 'static,
{
    let _admission = admission;
    let _cback = cback;
    match endpoint {
        Endpoint::Tcp(_host, _port) => do_if_enabled!(
            "tcp-transport",
            tcp::begin_accept(_host, _port, _admission, _cback).await
        ),
        Endpoint::Ipc(_path) => {
            #[cfg(all(feature = "ipc-transport", target_family = "unix"))]
            {
                if let Some(path) = _path {
                    ipc::begin_accept(&path, _admission, _cback).await
                } else {
                    Err(crate::error::ZmqError::Socket(
                        "Cannot begin accepting peers at an unnamed ipc socket",
                    ))
                }
            }
            #[cfg(not(all(feature = "ipc-transport", target_family = "unix")))]
            panic!("IPC transport is not available on this platform")
        }
    }
}

/// Frames an accepted connection's stream, keeping its slot, if it has one, until both halves of
/// the connection are dropped.
#[cfg(any(
    feature = "tcp-transport",
    all(feature = "ipc-transport", target_family = "unix")
))]
fn make_admitted_framed<T>(stream: T, slot: Option<ConnectionSlot>) -> FramedIo
where
    T: Framable + Unpin,
{
    match slot {
        Some(slot) => make_framed(SlottedStream {
            stream,
            _slot: slot,
        }),
        None => make_framed(stream),
    }
}

/// A stream [`make_framed`] splits into a connection's two halves.
#[cfg(feature = "tokio-runtime")]
pub(crate) trait Framable:
    tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Sync + 'static
{
}
#[cfg(feature = "tokio-runtime")]
impl<T> Framable for T where T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Sync + 'static {}

/// A stream [`make_framed`] splits into a connection's two halves.
#[cfg(any(feature = "async-std-runtime", feature = "async-dispatcher-runtime"))]
pub(crate) trait Framable:
    futures_io::AsyncRead + futures_io::AsyncWrite + Send + Sync + 'static
{
}
#[cfg(any(feature = "async-std-runtime", feature = "async-dispatcher-runtime"))]
impl<T> Framable for T where
    T: futures_io::AsyncRead + futures_io::AsyncWrite + Send + Sync + 'static
{
}

/// An accepted connection's stream together with the connection's slot in its socket's limit.
/// Both halves of a framed connection share the stream, so the slot is given back once the
/// connection is closed, whichever half goes last.
pub(crate) struct SlottedStream<T> {
    stream: T,
    _slot: ConnectionSlot,
}

#[cfg(feature = "tokio-runtime")]
impl<T> tokio::io::AsyncRead for SlottedStream<T>
where
    T: tokio::io::AsyncRead + Unpin,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_read(cx, buf)
    }
}

#[cfg(feature = "tokio-runtime")]
impl<T> tokio::io::AsyncWrite for SlottedStream<T>
where
    T: tokio::io::AsyncWrite + Unpin,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
}

#[cfg(any(feature = "async-std-runtime", feature = "async-dispatcher-runtime"))]
impl<T> futures_io::AsyncRead for SlottedStream<T>
where
    T: futures_io::AsyncRead + Unpin,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_read(cx, buf)
    }

    fn poll_read_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &mut [io::IoSliceMut<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_read_vectored(cx, bufs)
    }
}

#[cfg(any(feature = "async-std-runtime", feature = "async-dispatcher-runtime"))]
impl<T> futures_io::AsyncWrite for SlottedStream<T>
where
    T: futures_io::AsyncWrite + Unpin,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write_vectored(cx, bufs)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_close(cx)
    }
}

/// The writing half of a Tokio stream, written through `futures-io`. It forwards vectored writes,
/// which `tokio_util::compat` does not, so that a frame's header and body leave in one write.
#[cfg(feature = "tokio-runtime")]
struct TokioWriteHalf<W>(W);

#[cfg(feature = "tokio-runtime")]
impl<W> futures_io::AsyncWrite for TokioWriteHalf<W>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write_vectored(cx, bufs)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_shutdown(cx)
    }
}

#[allow(unused)]
#[cfg(feature = "tokio-runtime")]
fn make_framed<T>(stream: T) -> FramedIo
where
    T: Framable,
{
    use tokio_util::compat::TokioAsyncReadCompatExt;
    let (read, write) = tokio::io::split(stream);
    FramedIo::new(Box::new(read.compat()), Box::new(TokioWriteHalf(write)))
}

#[allow(unused)]
#[cfg(any(feature = "async-std-runtime", feature = "async-dispatcher-runtime"))]
fn make_framed<T>(stream: T) -> FramedIo
where
    T: Framable,
{
    use futures_util::AsyncReadExt;
    let (read, write) = stream.split();
    FramedIo::new(Box::new(read), Box::new(write))
}
