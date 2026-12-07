//! A thin Kafka client: it encodes one request, sends it on its connection and decodes the answer.

use std::{fmt, io, time::Duration};

use bytes::{BufMut, Bytes, BytesMut};
use mds_kafka_protocol::{ApiKey, Frame, Header, Request};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

/// How long a call waits for the broker's answer.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(30);

/// One connection to a broker.
#[derive(Debug)]
#[allow(clippy::struct_field_names)]
pub struct Client {
    stream: TcpStream,
    client_id: String,
    next_correlation_id: i32,
}

/// Why a call failed.
#[derive(Debug)]
pub enum ClientError {
    Io(io::Error),
    Protocol(mds_kafka_protocol::Error),
    CorrelationMismatch { sent: i32, got: i32 },
    UnexpectedBody,
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "io error: {e}"),
            Self::Protocol(e) => write!(f, "protocol error: {e}"),
            Self::CorrelationMismatch { sent, got } => {
                write!(f, "correlation id mismatch: sent {sent}, got {got}")
            }
            Self::UnexpectedBody => write!(f, "the answer's body is not the expected response"),
        }
    }
}

impl std::error::Error for ClientError {}

impl From<io::Error> for ClientError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<mds_kafka_protocol::Error> for ClientError {
    fn from(e: mds_kafka_protocol::Error) -> Self {
        Self::Protocol(e)
    }
}

fn is_closed(kind: io::ErrorKind) -> bool {
    matches!(
        kind,
        io::ErrorKind::UnexpectedEof
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
    )
}

impl Client {
    /// Opens a connection to `bootstrap`, a `host:port` address.
    ///
    /// # Errors
    ///
    /// Fails when the connection cannot be made.
    pub async fn connect(bootstrap: &str) -> Result<Client, ClientError> {
        let stream = TcpStream::connect(bootstrap).await?;
        Ok(Client {
            stream,
            client_id: "mds-kafka-conformance".to_owned(),
            next_correlation_id: 1,
        })
    }

    /// Sends `request` at `version` and decodes the answer.
    ///
    /// # Errors
    ///
    /// Fails on a transport or decoding error, a closed connection, or an answer for another
    /// request.
    pub async fn call<Q: Request>(
        &mut self,
        version: i16,
        request: Q,
    ) -> Result<Q::Response, ClientError> {
        let sent = self.next_correlation_id;
        self.next_correlation_id += 1;
        let header = Header::Request {
            api_key: Q::KEY,
            api_version: version,
            correlation_id: sent,
            client_id: Some(self.client_id.clone()),
        };
        let frame = Frame::request(header, request.into())?;
        let Some(answer) = self.call_bytes(&frame).await? else {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
        };
        let answer = Frame::response_from_bytes(answer, <Q::Response as ApiKey>::KEY, version)?;
        let got = answer.correlation_id()?;
        if got != sent {
            return Err(ClientError::CorrelationMismatch { sent, got });
        }
        Q::Response::try_from(answer.body).map_err(|_| ClientError::UnexpectedBody)
    }

    /// Sends an encoded frame, size prefix included, and returns the whole answer frame, size
    /// prefix included. `None` means the broker closed the connection.
    ///
    /// # Errors
    ///
    /// Fails on a transport error or when the broker does not answer within 30 s.
    pub async fn call_bytes(&mut self, frame: &[u8]) -> Result<Option<Bytes>, ClientError> {
        match self.stream.write_all(frame).await {
            Err(e) if is_closed(e.kind()) => return Ok(None),
            other => other?,
        }
        let mut size = [0_u8; 4];
        match timeout(ANSWER_TIMEOUT, self.stream.read_exact(&mut size)).await {
            Err(_) => return Err(io::Error::from(io::ErrorKind::TimedOut).into()),
            Ok(Err(e)) if is_closed(e.kind()) => return Ok(None),
            Ok(other) => {
                other?;
            }
        }
        let Ok(length) = usize::try_from(i32::from_be_bytes(size)) else {
            return Err(io::Error::from(io::ErrorKind::InvalidData).into());
        };
        let mut answer = BytesMut::with_capacity(4 + length);
        answer.put_slice(&size);
        answer.resize(4 + length, 0);
        match timeout(ANSWER_TIMEOUT, self.stream.read_exact(&mut answer[4..])).await {
            Err(_) => return Err(io::Error::from(io::ErrorKind::TimedOut).into()),
            Ok(Err(e)) if is_closed(e.kind()) => return Ok(None),
            Ok(other) => {
                other?;
            }
        }
        Ok(Some(answer.freeze()))
    }
}
