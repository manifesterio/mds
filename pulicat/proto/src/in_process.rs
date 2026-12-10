//! Real gRPC (HTTP/2 over tonic) between two parts of one process, with no sockets: every
//! connection is a [`tokio::io::duplex`] pair.
//!
//! [`pair`] returns the server side, [`Incoming`], to hand to tonic's `serve_with_incoming`, and
//! the client side, a [`Channel`] to build any generated client from. The channel opens a new
//! duplex pair each time it connects or reconnects.
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};
use tokio::sync::mpsc;
use tokio_stream::Stream;
use tonic::transport::server::Connected;
use tonic::transport::{Channel, Endpoint};

/// Bytes each direction of a connection buffers before a writer waits.
const DUPLEX_BUFFER: usize = 64 * 1024;

/// Connections the client side may have opened that the server has not accepted yet.
const PENDING_CONNECTIONS: usize = 16;

/// The server half of one connection.
#[derive(Debug)]
pub struct Conn(DuplexStream);

/// The server side of [`pair`]: yields one [`Conn`] for each connection the client side opens.
/// Once it is dropped, the client side can no longer connect.
#[derive(Debug)]
pub struct Incoming {
    connections: mpsc::Receiver<Conn>,
}

/// Makes a connected pair: the server side yields one duplex stream per client connection, the
/// client side is a tonic `Channel` that opens a new duplex pair on every (re)connect. The
/// channel connects lazily, on its first call.
#[must_use]
pub fn pair() -> (Incoming, Channel) {
    let (sender, connections) = mpsc::channel(PENDING_CONNECTIONS);
    let connector = tower::service_fn(move |_uri| {
        let sender = sender.clone();
        async move {
            let (client, server) = tokio::io::duplex(DUPLEX_BUFFER);
            sender.send(Conn(server)).await.map_err(|_| {
                io::Error::new(io::ErrorKind::ConnectionRefused, "the server side is gone")
            })?;
            Ok::<_, io::Error>(hyper_util::rt::TokioIo::new(client))
        }
    });
    let channel =
        Endpoint::from_static("http://in-process.invalid").connect_with_connector_lazy(connector);
    (Incoming { connections }, channel)
}

impl Stream for Incoming {
    type Item = Result<Conn, io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.connections.poll_recv(cx).map(|conn| conn.map(Ok))
    }
}

impl AsyncRead for Conn {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for Conn {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

impl Connected for Conn {
    type ConnectInfo = ();

    fn connect_info(&self) -> Self::ConnectInfo {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v1::kv_client::KvClient;
    use crate::v1::kv_server::{Kv, KvServer};
    use crate::v1::{
        GetRequest, GetResponse, ScanRequest, ScanResponse, SubmitRequest, SubmitResponse,
        TransactGetRequest, TransactGetResponse,
    };
    use std::time::Duration;
    use tokio::sync::oneshot;
    use tonic::transport::Server;
    use tonic::{Request, Response, Status};

    struct Fixed;

    #[tonic::async_trait]
    impl Kv for Fixed {
        async fn submit(
            &self,
            _: Request<SubmitRequest>,
        ) -> Result<Response<SubmitResponse>, Status> {
            Err(Status::unimplemented("submit"))
        }

        async fn get(&self, _: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
            Ok(Response::new(GetResponse {
                at: 42,
                state: None,
            }))
        }

        async fn transact_get(
            &self,
            _: Request<TransactGetRequest>,
        ) -> Result<Response<TransactGetResponse>, Status> {
            Err(Status::unimplemented("transact_get"))
        }

        async fn scan(&self, _: Request<ScanRequest>) -> Result<Response<ScanResponse>, Status> {
            Err(Status::unimplemented("scan"))
        }
    }

    /// Serves `Fixed`; sending on the returned sender stops the server.
    fn serve() -> (oneshot::Sender<()>, tokio::task::JoinHandle<()>, Channel) {
        let (incoming, channel) = pair();
        let (stop, stopped) = oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            Server::builder()
                .add_service(KvServer::new(Fixed))
                .serve_with_incoming_shutdown(incoming, async {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
        });
        (stop, server, channel)
    }

    async fn get_at(client: &mut KvClient<Channel>) -> Result<u64, Status> {
        let request = GetRequest {
            key: b"k".to_vec(),
            consistency: None,
        };
        client.get(request).await.map(|r| r.into_inner().at)
    }

    #[tokio::test]
    async fn a_client_calls_the_server() {
        let (_stop, _server, channel) = serve();
        let mut client = KvClient::new(channel);
        assert_eq!(get_at(&mut client).await.unwrap(), 42);
        let status = client
            .transact_get(TransactGetRequest {
                keys: vec![],
                consistency: None,
            })
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unimplemented);
    }

    #[tokio::test]
    async fn cloned_channels_both_work() {
        let (_stop, _server, channel) = serve();
        let mut one = KvClient::new(channel.clone());
        let mut two = KvClient::new(channel);
        assert_eq!(get_at(&mut one).await.unwrap(), 42);
        assert_eq!(get_at(&mut two).await.unwrap(), 42);
        assert_eq!(get_at(&mut one).await.unwrap(), 42);
    }

    #[tokio::test]
    async fn a_call_after_the_server_is_gone_fails() {
        let (stop, server, channel) = serve();
        let mut client = KvClient::new(channel);
        assert_eq!(get_at(&mut client).await.unwrap(), 42);
        stop.send(()).unwrap();
        server.await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(5), get_at(&mut client)).await;
        assert!(matches!(result, Ok(Err(_))), "{result:?}");
    }

    #[tokio::test]
    async fn a_call_when_the_server_never_started_fails() {
        let (incoming, channel) = pair();
        drop(incoming);
        let mut client = KvClient::new(channel);
        let result = tokio::time::timeout(Duration::from_secs(5), get_at(&mut client)).await;
        assert!(matches!(result, Ok(Err(_))), "{result:?}");
    }
}
