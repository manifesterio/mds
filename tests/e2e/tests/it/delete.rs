//! A file is deleted from S3 with one `DELETE` of its exact name, on the client that the process
//! makes: the object store client would otherwise send the request that deletes many objects.
use crate::common;
use manifester::bucket;
use mds_kafka_broker_core::ids::{FileName, RunId};
use mds_kafka_broker_storage::files::Files;
use object_store::path::Path;
use object_store::{Error, GetOptions, ObjectStore as _, PutMode, PutPayload};
use std::io::{BufRead as _, BufReader, Write as _};
use std::net::TcpListener;

const FILE: FileName = FileName {
    run: RunId(7),
    seq: 3,
};

#[tokio::test]
async fn one_file_is_one_delete_of_its_name() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    // Answers one request as S3 answers a delete, and returns its first line.
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let lines = BufReader::new(stream.try_clone().unwrap()).lines();
        let head = lines
            .map(Result::unwrap)
            .take_while(|line| !line.is_empty());
        let head: Vec<String> = head.collect();
        stream
            .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
            .unwrap();
        head[0].clone()
    });
    let store = bucket("logs", &common::s3(url)).unwrap();
    let deleted = Files::new(store.clone(), store, "c1").delete(FILE).await;
    assert_eq!(server.join().unwrap(), "DELETE /logs/c1/wal/7/3 HTTP/1.1");
    assert_eq!(deleted, Ok(()));
}

#[tokio::test]
async fn s3_deletes_a_file_by_its_name_and_one_that_is_gone_counts_as_deleted() {
    let test = "s3_deletes_a_file_by_its_name_and_one_that_is_gone_counts_as_deleted";
    let Ok(url) = std::env::var("S3_ENDPOINT") else {
        println!("skipped {test}: S3_ENDPOINT is not set");
        return;
    };
    let name = std::env::var("S3_BUCKET").unwrap_or_else(|_| "pulicat".to_owned());
    let store = bucket(&name, &common::s3(url)).unwrap();
    let object = Path::from(format!("{test}/wal/7/3"));
    let put = store.put_opts(&object, PutPayload::from("x"), PutMode::Overwrite.into());
    put.await.unwrap();
    let files = Files::new(store.clone(), store.clone(), test);
    assert_eq!(files.delete(FILE).await, Ok(()));
    let read = store.get_opts(&object, GetOptions::default()).await;
    let Err(Error::NotFound { .. }) = read else {
        panic!("expected NotFound, got {read:?}");
    };
    assert_eq!(files.delete(FILE).await, Ok(()), "sent again");
}
