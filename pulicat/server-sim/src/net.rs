//! gRPC over `turmoil`'s simulated TCP: the server accepts on a `turmoil` listener, a client
//! connects through a `turmoil` stream.
use hyper_util::rt::TokioIo;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::mpsc;
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::server::Connected;
use tonic::transport::{Channel, Endpoint};
use turmoil::net::{TcpListener, TcpStream};

/// How the connections a server host accepted are closed when the host is restarted.
///
/// Tokio drops the tasks of a stopped runtime in an order that depends on process-wide task ids,
/// and every connection that closes sends a message whose delay is drawn from the simulation's
/// random numbers, so the order would change what a run does. While a restart is under way the
/// connections are parked instead of closed, and [`Closing::finish`] closes them in the order
/// they were accepted.
#[derive(Debug, Default)]
pub struct Closing {
    restarting: AtomicBool,
    accepted: AtomicU64,
    parked: Mutex<Vec<(u64, TcpStream)>>,
}

impl Closing {
    fn parked(&self) -> std::sync::MutexGuard<'_, Vec<(u64, TcpStream)>> {
        self.parked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Call before the host is restarted: connections that drop from now on are parked.
    pub fn begin(&self) {
        self.restarting.store(true, Ordering::SeqCst);
    }

    /// Call on the restarted host: closes the parked connections in the order they were accepted.
    pub fn finish(&self) {
        self.restarting.store(false, Ordering::SeqCst);
        let mut parked = std::mem::take(&mut *self.parked());
        parked.sort_by_key(|(seq, _)| *seq);
        drop(parked);
    }

    /// `stream`, to or from `peer`, as a connection this parks when its host restarts. A host
    /// that opens connections as well as accepting them tracks both.
    pub fn track(self: &Arc<Self>, stream: TcpStream, peer: SocketAddr) -> Accepted {
        Accepted {
            stream: Some(stream),
            seq: self.accepted.fetch_add(1, Ordering::SeqCst),
            closing: Arc::clone(self),
            peer,
        }
    }
}

/// One accepted connection, in the form tonic's server takes.
#[derive(Debug)]
pub struct Accepted {
    stream: Option<TcpStream>,
    seq: u64,
    closing: Arc<Closing>,
    peer: SocketAddr,
}

impl Accepted {
    fn stream(&mut self) -> Pin<&mut TcpStream> {
        let stream = self.stream.as_mut().expect("a stream lives until dropped");
        Pin::new(stream)
    }

    /// The address at the other end.
    pub fn peer(&self) -> SocketAddr {
        self.peer
    }
}

impl Drop for Accepted {
    fn drop(&mut self) {
        if let Some(stream) = self.stream.take()
            && self.closing.restarting.load(Ordering::SeqCst)
        {
            self.closing.parked().push((self.seq, stream));
        }
    }
}

impl AsyncRead for Accepted {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.stream().poll_read(cx, buf)
    }
}

impl AsyncWrite for Accepted {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.stream().poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.stream().poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.stream().poll_shutdown(cx)
    }
}

impl Connected for Accepted {
    type ConnectInfo = ();

    fn connect_info(&self) -> Self::ConnectInfo {}
}

/// The connections a listener accepts, as a stream for `serve_with`. Dropping the stream stops
/// the accepting.
#[derive(Debug)]
pub struct Incoming {
    accepted: ReceiverStream<io::Result<Accepted>>,
    task: tokio::task::JoinHandle<()>,
}

impl Stream for Incoming {
    type Item = io::Result<Accepted>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.accepted).poll_next(cx)
    }
}

impl Drop for Incoming {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The connections `listener` accepts. A task of the current host does the accepting, so it ends
/// when the host crashes.
pub fn incoming(listener: Arc<TcpListener>, closing: Arc<Closing>) -> Incoming {
    let (accepted, stream) = mpsc::channel(16);
    let task = tokio::spawn(async move {
        loop {
            let next = listener
                .accept()
                .await
                .map(|(stream, peer)| closing.track(stream, peer));
            if accepted.send(next).await.is_err() {
                break;
            }
        }
    });
    Incoming {
        accepted: ReceiverStream::new(stream),
        task,
    }
}

/// A channel to port `port` of host `host`. It connects on its first call and again after the
/// connection breaks, which is how a client finds a server that restarted.
pub fn channel(host: &str, port: u16) -> Channel {
    let target = (host.to_owned(), port);
    let connector = tower::service_fn(move |_uri| {
        let target = target.clone();
        async move { Ok::<_, io::Error>(TokioIo::new(TcpStream::connect(target).await?)) }
    });
    Endpoint::from_static("http://sim.invalid").connect_with_connector_lazy(connector)
}

/// Like [`channel`], but every connection it opens is tracked by `closing`, so that the
/// connections of a host that restarts close in the order they were opened.
pub fn tracked_channel(host: &str, port: u16, closing: Arc<Closing>) -> Channel {
    let target = (host.to_owned(), port);
    let connector = tower::service_fn(move |_uri| {
        let (target, closing) = (target.clone(), Arc::clone(&closing));
        async move {
            let stream = TcpStream::connect(target).await?;
            let peer = stream.peer_addr()?;
            Ok::<_, io::Error>(TokioIo::new(closing.track(stream, peer)))
        }
    });
    Endpoint::from_static("http://sim.invalid").connect_with_connector_lazy(connector)
}
