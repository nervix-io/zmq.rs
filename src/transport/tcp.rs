#[cfg(feature = "tokio-runtime")]
use tokio::net::{TcpListener, TcpStream};

#[cfg(any(feature = "async-std-runtime", feature = "async-dispatcher-runtime"))]
use async_std::net::{TcpListener, TcpStream};

use super::{make_admitted_framed, make_framed};
use super::{AcceptStopHandle, Admission, Admitted};
use crate::async_rt;
use crate::codec::FramedIo;
use crate::endpoint::{Endpoint, Host, Port};
use crate::task_handle::TaskHandle;
use crate::{ZmqError, ZmqResult};

use futures_util::{select, FutureExt};

pub(crate) async fn connect(host: &Host, port: Port) -> ZmqResult<(FramedIo, Endpoint)> {
    let raw_socket = TcpStream::connect((host.to_string().as_str(), port)).await?;
    // For some reason set_nodelay doesn't work on windows. See
    // https://github.com/zeromq/zmq.rs/issues/148 for details
    #[cfg(not(windows))]
    raw_socket.set_nodelay(true)?;
    let peer_addr = raw_socket.peer_addr()?;

    Ok((make_framed(raw_socket), Endpoint::from_tcp_addr(peer_addr)))
}

pub(crate) async fn begin_accept<T, R>(
    mut host: Host,
    port: Port,
    admission: Admission<R>,
    cback: impl Fn(ZmqResult<(FramedIo, Endpoint)>) -> T + Send + 'static,
) -> ZmqResult<(Endpoint, AcceptStopHandle)>
where
    T: std::future::Future<Output = ()> + Send + 'static,
    R: Fn(Endpoint, usize) + Send + 'static,
{
    let listener = TcpListener::bind((host.to_string().as_str(), port)).await?;
    let resolved_addr = listener.local_addr()?;
    let (stop_channel, stop_callback) = futures_channel::oneshot::channel::<()>();
    let task_handle = async_rt::task::spawn(async move {
        let mut stop_callback = stop_callback.fuse();
        loop {
            select! {
                incoming = listener.accept().fuse() => {
                    let (raw_socket, remote_addr) = match incoming {
                        Ok(accepted) => accepted,
                        Err(err) => {
                            let retry_delay = admission.retry_delay_after(&err);
                            async_rt::task::spawn(cback(Err(err.into())));
                            if let Some(retry_delay) = retry_delay {
                                let retry_delay = async_rt::task::sleep(retry_delay).fuse();
                                futures_util::pin_mut!(retry_delay);
                                select! {
                                    _ = retry_delay => {},
                                    _ = stop_callback => break,
                                }
                            }
                            continue;
                        }
                    };
                    let remote = Endpoint::from_tcp_addr(remote_addr);
                    match admission.admit() {
                        Admitted::Refused { max_connections } => {
                            drop(raw_socket);
                            (admission.refused)(remote, max_connections);
                        }
                        Admitted::Connection(slot) => {
                            let maybe_accepted = raw_socket
                                .set_nodelay(true)
                                .map(|()| (make_admitted_framed(raw_socket, slot), remote))
                                .map_err(ZmqError::from);
                            async_rt::task::spawn(cback(maybe_accepted));
                        }
                    }
                }
                _ = stop_callback => {
                    break
                }
            }
        }
        Ok(())
    });
    debug_assert_ne!(resolved_addr.port(), 0);
    let port = resolved_addr.port();
    let resolved_host: Host = resolved_addr.ip().into();
    if let Host::Ipv4(ip) = host {
        debug_assert_eq!(ip, resolved_addr.ip());
        host = resolved_host;
    } else if let Host::Ipv6(ip) = host {
        debug_assert_eq!(ip, resolved_addr.ip());
        host = resolved_host;
    }
    Ok((
        Endpoint::Tcp(host, port),
        AcceptStopHandle(TaskHandle::new(stop_channel, task_handle)),
    ))
}
