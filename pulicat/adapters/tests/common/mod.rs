//! Helpers shared by the adapter integration tests.
use std::net::SocketAddr;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;

/// Starts a server that accepts connections and never answers, so every request sent to it ends
/// at the caller's deadline. Each accepted socket stays open: its bytes are read and discarded
/// and nothing is ever written. The server lives as long as the test's runtime.
pub async fn black_hole() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut sink = [0u8; 4096];
                while matches!(socket.read(&mut sink).await, Ok(n) if n > 0) {}
            });
        }
    });
    addr
}
