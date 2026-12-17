//! The Kafka listener: length-prefixed frames on each accepted connection.
use crate::dispatch::{Answer, dispatch, unsupported_version};
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::advertised::served;
use mds_kafka_broker_core::cluster::ClientOrigin;
use mds_kafka_protocol::{Body, Frame, Header};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::sleep;
use tokio_stream::{Stream, StreamExt};

/// The largest frame accepted, as Kafka's default `socket.request.max.bytes`.
const MAX_FRAME: usize = 104_857_600;

/// The smallest frame: a request header with no client id.
const MIN_FRAME: usize = 10;

/// How many requests a connection reads ahead of the one being handled.
const READ_AHEAD: usize = 4;

/// How many answers of a connection may wait to be sent, in order.
const PENDING: usize = 8;

/// The pause after a failed accept, so that a persistent failure does not spin.
const ACCEPT_PAUSE: Duration = Duration::from_millis(100);

/// One accepted connection and the address it came from.
#[derive(Debug)]
pub struct Accepted<Io> {
    pub io: Io,
    pub peer: IpAddr,
}

/// What every connection waits on before it reads the next request header. It is how a broker
/// that is holding too much work slows its clients down. It is always open for now.
#[derive(Clone, Debug, Default)]
pub struct ReadGate {}

impl ReadGate {
    /// A gate that never closes.
    pub fn always_open() -> Self {
        Self {}
    }

    /// Returns when reading is allowed.
    pub async fn wait(&self) {}
}

/// Serves every connection `incoming` yields until the stream ends or the future is dropped.
///
/// Each connection reads frames (a 4-byte big-endian size, then the request) and reads ahead,
/// but answers in the order the requests came. The connection is closed for an API that is not
/// advertised, for a version outside the range served (except ApiVersions, see
/// `dispatch::unsupported_version`), and for a frame that cannot be decoded. Every other error
/// is answered in the response.
///
/// Dropping the future also closes every connection it accepted, which is how a run that ends
/// stops answering; `incoming` stays with the caller for the next run.
///
/// An `Err` from `incoming` is a failed accept and nothing else: it is logged, and accepting goes
/// on after a short pause. A connection's own failures only close that connection. When
/// `incoming` ends, the connections still open are served until they close.
pub(crate) async fn serve<S, Io>(incoming: &mut S, state: Arc<BrokerState>, gate: ReadGate)
where
    S: Stream<Item = io::Result<Accepted<Io>>> + Unpin,
    Io: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = incoming.next() => match accepted {
                Some(Ok(Accepted { io, peer })) => {
                    connections.spawn(connection(io, peer, Arc::clone(&state), gate.clone()));
                }
                Some(Err(error)) => {
                    tracing::warn!(%error, "could not accept a connection");
                    sleep(ACCEPT_PAUSE).await;
                }
                None => break,
            },
            Some(_) = connections.join_next() => {}
        }
    }
    while connections.join_next().await.is_some() {}
}

/// A request read from a connection, with the way to answer it.
struct Queued {
    ctx: RequestContext,
    /// The decoded request, or the answer for one that is not decoded.
    work: Result<Body, Answer>,
}

/// One connection: a reader that reads ahead into a small queue, and a worker that handles the
/// requests one after another and sends their answers in order. It returns when both are done,
/// or when the worker stops.
async fn connection<Io>(io: Io, peer: IpAddr, state: Arc<BrokerState>, gate: ReadGate)
where
    Io: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (read, write) = tokio::io::split(io);
    let (queue, requests) = mpsc::channel(READ_AHEAD);
    let reader = read_requests(read, peer, gate, queue);
    let worker = answer_requests(write, requests, &state);
    tokio::pin!(reader, worker);
    tokio::select! {
        () = &mut worker => {}
        () = &mut reader => worker.await,
    }
}

/// Reads requests until the client closes, sends a bad frame, or asks for something that is not
/// served. Ends by dropping the queue, so the worker answers what was read and then stops.
async fn read_requests<R: AsyncRead + Unpin>(
    mut read: R,
    peer: IpAddr,
    gate: ReadGate,
    queue: mpsc::Sender<Queued>,
) {
    loop {
        gate.wait().await;
        let Some(frame) = read_frame(&mut read).await else {
            return;
        };
        let Some(queued) = classify(&frame, peer) else {
            return;
        };
        if queue.send(queued).await.is_err() {
            return;
        }
    }
}

/// The next frame with its size prefix, or `None` when the connection ended or the size is not
/// one a request can have. The buffer grows only as bytes arrive.
async fn read_frame<R: AsyncRead + Unpin>(read: &mut R) -> Option<Vec<u8>> {
    let size = read.read_i32().await.ok()?;
    let size = usize::try_from(size)
        .ok()
        .filter(|size| (MIN_FRAME..=MAX_FRAME).contains(size))?;
    let mut frame = i32::try_from(size).ok()?.to_be_bytes().to_vec();
    (&mut *read)
        .take(size as u64)
        .read_to_end(&mut frame)
        .await
        .ok()?;
    (frame.len() == 4 + size).then_some(frame)
}

/// Looks at the api key and version before the body is decoded. `None` closes the connection.
fn classify(frame: &[u8], peer: IpAddr) -> Option<Queued> {
    let key = i16::from_be_bytes(frame.get(4..6)?.try_into().ok()?);
    let version = i16::from_be_bytes(frame.get(6..8)?.try_into().ok()?);
    let correlation_id = i32::from_be_bytes(frame.get(8..12)?.try_into().ok()?);
    let (_, versions) = served().find(|(served, _)| *served == key)?;
    let client = |client_id| ClientOrigin {
        client_id,
        address: peer,
    };
    if !(versions.min..=versions.max).contains(&version) {
        let ctx = RequestContext {
            client: client(None),
            api_version: version,
            correlation_id,
        };
        return match unsupported_version(key) {
            Answer::Close => None,
            answer => Some(Queued {
                ctx,
                work: Err(answer),
            }),
        };
    }
    let decoded = Frame::request_from_bytes(frame).ok()?;
    let client_id = decoded.client_id().ok()?.map(str::to_owned);
    let ctx = RequestContext {
        client: client(client_id),
        api_version: version,
        correlation_id,
    };
    Some(Queued {
        ctx,
        work: Ok(decoded.body),
    })
}

/// Handles the queued requests one at a time, and sends their answers in the same order. A
/// request whose answer comes later, a produce waiting for its commits, is over for the handling,
/// so the next request is handled meanwhile; at most `PENDING` answers wait to be sent. Stops when
/// the queue ends or a request closes the connection.
async fn answer_requests<W: AsyncWrite + Unpin>(
    write: W,
    requests: mpsc::Receiver<Queued>,
    state: &BrokerState,
) {
    // Besides those queued, one answer is being sent and one waits to be queued.
    let (answers, pending) = mpsc::channel(PENDING - 2);
    let handling = handle_requests(requests, answers, state);
    let sending = send_answers(write, pending);
    tokio::pin!(handling, sending);
    tokio::select! {
        () = &mut sending => {}
        () = &mut handling => sending.await,
    }
}

/// Handles each request in turn and passes on its answer, until the requests end or one closes
/// the connection.
async fn handle_requests(
    mut requests: mpsc::Receiver<Queued>,
    answers: mpsc::Sender<(RequestContext, Answer)>,
    state: &BrokerState,
) {
    while let Some(Queued { ctx, work }) = requests.recv().await {
        let answer = match work {
            Ok(body) => dispatch(state, &ctx, body).await,
            Err(answer) => answer,
        };
        let close = matches!(answer, Answer::Close);
        if answers.send((ctx, answer)).await.is_err() || close {
            return;
        }
    }
}

/// Sends each answer in turn, waiting for one that comes later, until the answers end, one closes
/// the connection, or a write fails.
async fn send_answers<W: AsyncWrite + Unpin>(
    mut write: W,
    mut pending: mpsc::Receiver<(RequestContext, Answer)>,
) {
    while let Some((ctx, answer)) = pending.recv().await {
        let (api_version, body) = match answer {
            Answer::Respond(body) => (ctx.api_version, body),
            Answer::RespondAt { api_version, body } => (api_version, body),
            Answer::Later(later) => (ctx.api_version, later.ready().await),
            Answer::Nothing => continue,
            Answer::Close => return,
        };
        let header = Header::Response {
            correlation_id: ctx.correlation_id,
        };
        let api_key = body.api_key();
        let Ok(bytes) = Frame::response(header, body, api_key, api_version) else {
            tracing::error!(api_key, "could not encode an answer");
            return;
        };
        if write.write_all(&bytes).await.is_err() {
            return;
        }
    }
}

/// Binds `address` and returns the accepted connections as a stream for [`serve`], with the
/// address bound (the real port when `address` has port 0).
///
/// # Errors
/// The address cannot be bound.
pub async fn bind(
    address: SocketAddr,
) -> io::Result<(
    impl Stream<Item = io::Result<Accepted<TcpStream>>> + Send + Unpin + 'static,
    SocketAddr,
)> {
    let listener = TcpListener::bind(address).await?;
    let bound = listener.local_addr()?;
    Ok((Incoming(listener), bound))
}

/// The connections a listener accepts, with the peer address the accept gave. An `Err` is a
/// failed accept; a connection whose `TCP_NODELAY` cannot be set is served without it.
#[derive(Debug)]
struct Incoming(TcpListener);

impl Stream for Incoming {
    type Item = io::Result<Accepted<TcpStream>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let accepted = ready!(self.0.poll_accept(cx)).map(|(io, peer)| {
            if let Err(error) = io.set_nodelay(true) {
                tracing::debug!(%error, "could not set TCP_NODELAY");
            }
            Accepted {
                io,
                peer: peer.ip(),
            }
        });
        Poll::Ready(Some(accepted))
    }
}
