//! How the `DynamoDB` store answers when the endpoint cannot be reached, or reaches nobody. These
//! tests need no `DynamoDB`.
mod common;

use pulicat_adapters::{DynamoClient, DynamoEndpoint, DynamoStore, StaticCredentials, connect};
use pulicat_core::{
    CasStore, ReadError, StoreKey, StoreValue, TableName, VirtualTableId, WriteError, chain_key,
};
use std::net::SocketAddr;
use std::time::Duration;

async fn client(addr: SocketAddr) -> DynamoClient {
    connect(&DynamoEndpoint {
        endpoint_url: Some(format!("http://{addr}")),
        region: "us-east-1".to_owned(),
        request_timeout: Duration::from_millis(500),
        static_credentials: Some(StaticCredentials {
            access_key: "test".to_owned(),
            secret_key: "test".to_owned(),
        }),
    })
    .await
}

async fn store(addr: SocketAddr) -> DynamoStore {
    let table = TableName::try_from("connect-test".to_owned()).unwrap();
    let vt = VirtualTableId::try_from("main".to_owned()).unwrap();
    DynamoStore::new(client(addr).await, table, vt).unwrap()
}

fn key() -> StoreKey {
    chain_key()
}
fn value() -> StoreValue {
    StoreValue::try_from(vec![1]).unwrap()
}

/// An address on this host that nothing listens on.
async fn closed_port() -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap()
}

#[tokio::test]
async fn refused_connection_is_unavailable() {
    let store = store(closed_port().await).await;
    assert_eq!(
        store.put_if_absent(key(), value()).await.value,
        Err(WriteError::Unavailable)
    );
    assert_eq!(store.get(key()).await.value, Err(ReadError::Unavailable));
}

#[tokio::test]
async fn unanswered_write_is_indeterminate() {
    let store = store(common::black_hole().await).await;
    assert_eq!(
        store.put_if_absent(key(), value()).await.value,
        Err(WriteError::Indeterminate)
    );
}
