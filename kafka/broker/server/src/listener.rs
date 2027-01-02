//! The Kafka listener: length-prefixed frames on each accepted connection.
use crate::dispatch::{dispatch, unsupported_version};
use crate::gate::{Held, ReadGate};
use crate::handlers::Answer;
use crate::state::{BrokerState, RequestContext};
use mds_kafka_broker_core::advertised::handled;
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
use tokio::time::{sleep, timeout};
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

/// How long a client may send nothing in the middle of a request, or take no byte of an answer,
/// before its connection is closed, so that a client that stops does not hold its room for ever.
const STALL: Duration = Duration::from_secs(10);

/// One accepted connection and the address it came from.
#[derive(Debug)]
pub struct Accepted<Io> {
    pub io: Io,
    pub peer: IpAddr,
}

/// Serves every connection `incoming` yields until the stream ends or the future is dropped.
///
/// Each connection reads frames (a 4-byte big-endian size, then the request) and reads ahead,
/// but answers in the order the requests came. The connection is closed for an API that is not
/// advertised, for a version outside the range handled (except ApiVersions, see
/// `dispatch::unsupported_version`), and for a frame that cannot be decoded. Every other error
/// is answered in the response.
///
/// Dropping the future also closes every connection it accepted, which is how a run that ends
/// stops answering; `incoming` stays with the caller for the next run.
///
/// Each request holds room in `gate` from just after its size is read until it is answered, and
/// a produce until its batches are stored or refused as well. While there is no room, no request
/// is read and no connection is accepted; nothing is refused for it. The answer to a fetch holds
/// room in the state's fetch gate until it is written; while that has no room, a connection that
/// has sent a fetch reads no further request.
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
            accepted = async { gate.wait().await; incoming.next().await } => match accepted {
                Some(Ok(Accepted { io, peer })) => {
                    connections.spawn(secured(io, peer, Arc::clone(&state), gate.clone()));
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

/// One accepted connection: over TLS when the broker has a certificate, once its handshake is
/// complete, and as it came when the broker has none.
async fn secured<Io>(io: Io, peer: IpAddr, state: Arc<BrokerState>, gate: ReadGate)
where
    Io: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let Some(tls) = state.tls().cloned() else {
        return connection(io, peer, state, gate).await;
    };
    if let Some(io) = tls.accept(io).await {
        connection(io, peer, state, gate).await;
    }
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
    let fetch_gate = state.fetch_gate().clone();
    let reader = read_requests(read, peer, (gate, fetch_gate), queue);
    let worker = answer_requests(write, requests, &state);
    tokio::pin!(reader, worker);
    tokio::select! {
        () = &mut worker => {}
        () = &mut reader => worker.await,
    }
}

/// Reads requests until the client closes, stalls in the middle of a request, sends a bad frame,
/// or asks for something that is not served. Once the client has sent a fetch, each request waits
/// for room in the fetch gate after its size is read. Ends by dropping the queue, so the worker answers
/// what was read and then stops.
async fn read_requests<R: AsyncRead + Unpin>(
    mut read: R,
    peer: IpAddr,
    (gate, fetch_gate): (ReadGate, ReadGate),
    queue: mpsc::Sender<Queued>,
) {
    let mut fetched = false;
    loop {
        let waiting_for = fetched.then_some(&fetch_gate);
        let Some((frame, held)) = read_frame(&mut read, &gate, waiting_for).await else {
            return;
        };
        let queued = classify(&frame, peer, held);
        drop(frame);
        let Some(queued) = queued else {
            return;
        };
        fetched |= matches!(queued.work, Ok(Body::FetchRequest(_)));
        if queue.send(queued).await.is_err() {
            return;
        }
    }
}

/// The next frame with its size prefix and the room it holds, or `None` when the connection
/// ended, the size is not one a request can have, or the client sent nothing for `STALL` once the
/// room was taken. With `fetch_gate`, takes the room only once that has some too.
async fn read_frame<R: AsyncRead + Unpin>(
    read: &mut R,
    gate: &ReadGate,
    fetch_gate: Option<&ReadGate>,
) -> Option<(Vec<u8>, Held)> {
    let size = read.read_i32().await.ok()?;
    let size = usize::try_from(size)
        .ok()
        .filter(|size| (MIN_FRAME..=MAX_FRAME).contains(size))?;
    if let Some(fetch_gate) = fetch_gate {
        fetch_gate.wait().await;
    }
    let held = gate.admit(4 + size).await?;
    let mut frame = vec![0; 4 + size];
    frame[..4].copy_from_slice(&i32::try_from(size).ok()?.to_be_bytes());
    let mut filled = 4;
    while filled < frame.len() {
        let got = timeout(STALL, read.read(&mut frame[filled..])).await;
        match got {
            Ok(Ok(0) | Err(_)) | Err(_) => return None,
            Ok(Ok(got)) => filled += got,
        }
    }
    Some((frame, held))
}

/// Looks at the api key and version before the body is decoded. `None` closes the connection.
fn classify(frame: &[u8], peer: IpAddr, held: Held) -> Option<Queued> {
    let key = i16::from_be_bytes(frame.get(4..6)?.try_into().ok()?);
    let version = i16::from_be_bytes(frame.get(6..8)?.try_into().ok()?);
    let correlation_id = i32::from_be_bytes(frame.get(8..12)?.try_into().ok()?);
    let (_, versions) = handled().find(|(handled, _)| *handled == key)?;
    let client = |client_id| ClientOrigin {
        client_id,
        address: peer,
    };
    if !(versions.min..=versions.max).contains(&version) {
        let ctx = RequestContext {
            client: client(None),
            api_version: version,
            correlation_id,
            held,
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
        held,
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

/// Sends each answer in turn, waiting for one that comes later, until the answers end or one
/// closes the connection, and then shuts the write side down, which tells a TLS client that the
/// stream was not cut. A write that fails or makes no progress for `STALL` ends it at once.
async fn send_answers<W: AsyncWrite + Unpin>(
    mut write: W,
    mut pending: mpsc::Receiver<(RequestContext, Answer)>,
) {
    while let Some((ctx, answer)) = pending.recv().await {
        let (api_version, body, _room) = match answer {
            Answer::Respond(body) => (ctx.api_version, body, None),
            Answer::RespondAt { api_version, body } => (api_version, body, None),
            Answer::Later(later) => {
                let (body, room) = later.ready().await;
                (ctx.api_version, body, room)
            }
            Answer::Nothing => continue,
            Answer::Close => break,
        };
        let header = Header::Response {
            correlation_id: ctx.correlation_id,
        };
        let api_key = body.api_key();
        let Ok(bytes) = Frame::response(header, body, api_key, api_version) else {
            tracing::error!(api_key, "could not encode an answer");
            break;
        };
        if !write_moving(&mut write, &bytes).await {
            return;
        }
    }
    // A client that has gone, or takes nothing, is closed all the same when the connection drops.
    let _ = timeout(STALL, write.shutdown()).await;
}

/// Writes all of `bytes`, as long as each write takes some within `STALL`, then flushes within
/// `STALL`, since a TLS stream holds back what it has taken. `false` when one does not, or fails.
async fn write_moving<W: AsyncWrite + Unpin>(write: &mut W, mut bytes: &[u8]) -> bool {
    while !bytes.is_empty() {
        match timeout(STALL, write.write(bytes)).await {
            Ok(Ok(0) | Err(_)) | Err(_) => return false,
            Ok(Ok(written)) => bytes = &bytes[written..],
        }
    }
    matches!(timeout(STALL, write.flush()).await, Ok(Ok(())))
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
