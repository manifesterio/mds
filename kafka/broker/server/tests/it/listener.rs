use crate::common::{Fake, Serving, api_versions_request, decode_answer, framed, start_on};
use bytes::Bytes;
use mds_kafka_broker_server::listener::bind;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio::time::timeout;

/// Whether the broker has closed the connection: a read ends at once instead of waiting.
async fn closed(conn: &mut crate::common::Conn) -> bool {
    let mut byte = [0_u8; 1];
    match timeout(Duration::from_secs(1), conn.0.read(&mut byte)).await {
        Ok(read) => matches!(read, Ok(0) | Err(_)),
        Err(_) => false,
    }
}

#[tokio::test(start_paused = true)]
async fn pipelined_requests_are_answered_in_order() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let versions = [(3, 1), (0, 2), (4, 3), (2, 4)];
    let mut all = Vec::new();
    for (version, correlation_id) in versions {
        all.extend_from_slice(&api_versions_request(version, correlation_id));
    }
    conn.send(&all).await;
    for (version, correlation_id) in versions {
        let frame = conn.read_frame().await.expect("an answer");
        assert_eq!(decode_answer(frame, version).0, correlation_id);
    }
}

#[tokio::test(start_paused = true)]
async fn a_frame_sent_in_pieces_is_answered_once_whole() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let request = api_versions_request(3, 9);
    for piece in request.chunks(3) {
        conn.send(piece).await;
        tokio::task::yield_now().await;
    }
    let frame = conn.read_frame().await.expect("an answer");
    assert_eq!(decode_answer(frame, 3).0, 9);
}

#[tokio::test(start_paused = true)]
async fn a_half_sent_frame_gets_no_answer_and_stays_open() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let request = api_versions_request(3, 9);
    conn.send(&request[..request.len() - 1]).await;
    assert!(
        !closed(&mut conn).await,
        "the broker closed on a frame that is not whole"
    );
}

#[tokio::test(start_paused = true)]
async fn a_size_above_the_limit_closes_the_connection() {
    let serving = Serving::start().await;
    for size in [104_857_601, i32::MAX] {
        let mut conn = serving.connect().await;
        conn.send(&framed(size, &[0; 20])).await;
        assert!(closed(&mut conn).await, "size {size} was not refused");
    }
}

#[tokio::test(start_paused = true)]
async fn a_size_at_the_limit_waits_for_the_frame() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    conn.send(&framed(104_857_600, &[0, 18, 0, 3])).await;
    assert!(
        !closed(&mut conn).await,
        "a frame of the largest size was refused"
    );
}

#[tokio::test(start_paused = true)]
async fn a_size_below_a_header_closes_the_connection() {
    let serving = Serving::start().await;
    for size in [0, 3, 9, -1, i32::MIN] {
        let mut conn = serving.connect().await;
        conn.send(&framed(size, &[0; 20])).await;
        assert!(closed(&mut conn).await, "size {size} was not refused");
    }
}

#[tokio::test(start_paused = true)]
async fn garbage_closes_the_connection_without_an_answer() {
    let serving = Serving::start().await;
    let garbage: [&[u8]; 4] = [
        // ApiVersions v3 whose client id claims more bytes than the frame holds.
        &[0, 18, 0, 3, 0, 0, 0, 5, 0x7f, 0xff, 1, 2, 3, 4],
        // An API that is not advertised, as Kafka closes for: LeaderAndIsr, Metadata (planned), unknown.
        &[0, 4, 0, 0, 0, 0, 0, 7, 0, 1, b'c'],
        &[0, 3, 0, 0, 0, 0, 0, 7, 0, 1, b'c'],
        &[0x03, 0xe7, 0, 0, 0, 0, 0, 7, 0, 1, b'c'],
    ];
    for bytes in garbage {
        let mut conn = serving.connect().await;
        conn.send(&framed(i32::try_from(bytes.len()).unwrap(), bytes))
            .await;
        assert!(conn.read_frame().await.is_none(), "{bytes:?} was answered");
    }
}

#[tokio::test(start_paused = true)]
async fn requests_before_a_bad_one_are_answered_first() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let mut all = api_versions_request(3, 1).to_vec();
    all.extend_from_slice(&framed(11, &[0, 4, 0, 0, 0, 0, 0, 7, 0, 1, b'c']));
    conn.send(&all).await;
    let frame = conn
        .read_frame()
        .await
        .expect("the answer before the bad request");
    assert_eq!(decode_answer(frame, 3).0, 1);
    assert!(conn.read_frame().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn an_unsupported_api_versions_version_is_answered_in_version_0() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    for version in [5_i16, 99, -1] {
        let [high, low] = version.to_be_bytes();
        let request = [0, 18, high, low, 0, 0, 0, 7, 0, 1, b'c', 0];
        conn.send(&framed(12, &request)).await;
        let frame = conn.read_frame().await.expect("an answer in version 0");
        let (correlation_id, answer) = decode_answer(frame, 0);
        assert_eq!(correlation_id, 7);
        assert_eq!(answer.error_code, 35, "UNSUPPORTED_VERSION for v{version}");
        let keys = answer.api_keys.unwrap_or_default();
        assert_eq!(keys.len(), 1, "only the ApiVersions range");
        assert_eq!(
            (keys[0].api_key, keys[0].min_version, keys[0].max_version),
            (18, 0, 4)
        );
    }
    let (correlation_id, answer) = conn.api_versions(3, 8).await;
    assert_eq!(
        (correlation_id, answer.error_code),
        (8, 0),
        "the connection goes on"
    );
}

#[tokio::test(start_paused = true)]
async fn a_client_that_stops_sending_still_gets_its_answers() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    conn.send(&api_versions_request(3, 1)).await;
    conn.send(&api_versions_request(3, 2)).await;
    tokio::io::AsyncWriteExt::shutdown(&mut conn.0)
        .await
        .unwrap();
    for correlation_id in [1, 2] {
        let frame = conn.read_frame().await.expect("an answer");
        assert_eq!(decode_answer(frame, 3).0, correlation_id);
    }
    assert!(conn.read_frame().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn one_bad_connection_does_not_affect_another() {
    let serving = Serving::start().await;
    let mut good = serving.connect().await;
    let mut bad = serving.connect().await;
    assert_eq!(good.api_versions(3, 1).await.0, 1);
    bad.send(&framed(-1, &[0; 8])).await;
    assert!(bad.read_frame().await.is_none());
    assert_eq!(good.api_versions(3, 2).await.0, 2);
    assert_eq!(serving.connect().await.api_versions(0, 3).await.0, 3);
}

#[tokio::test(start_paused = true)]
async fn a_panic_in_one_connection_does_not_affect_another() {
    let serving = Serving::start().await;
    let mut good = serving.connect().await;
    assert_eq!(good.api_versions(3, 1).await.0, 1);
    let mut panicking = serving.connect_panicking().await;
    assert!(
        panicking.read_frame().await.is_none(),
        "the panicking connection stays open"
    );
    assert_eq!(good.api_versions(3, 2).await.0, 2);
    assert_eq!(serving.connect().await.api_versions(0, 3).await.0, 3);
    assert!(!serving.task.is_finished(), "the listener stopped");
}

#[tokio::test(start_paused = true)]
async fn an_accept_error_does_not_end_the_listener() {
    let serving = Serving::start().await;
    serving.accept_fails().await;
    let mut conn = serving.connect().await;
    assert_eq!(conn.api_versions(3, 5).await.0, 5);
    assert!(!serving.task.is_finished());
}

#[tokio::test(start_paused = true)]
async fn dropping_serve_closes_every_connection() {
    let serving = Serving::start().await;
    let mut first = serving.connect().await;
    let mut second = serving.connect().await;
    assert_eq!(first.api_versions(3, 1).await.0, 1);
    assert_eq!(second.api_versions(3, 2).await.0, 2);
    serving.task.abort();
    assert!(first.read_frame().await.is_none());
    assert!(second.read_frame().await.is_none());
}

/// Real TCP and real time: a paused clock would skip the very pauses this test looks for.
#[tokio::test]
async fn connections_reset_before_their_accept_do_not_slow_the_others() {
    let process = start_on(&Fake::default(), Duration::from_secs(30))
        .await
        .unwrap();
    let (incoming, addr) = bind(([127, 0, 0, 1], 0).into()).await.unwrap();
    for _ in 0..30 {
        let doomed = TcpStream::connect(addr).await.unwrap();
        doomed.set_zero_linger().unwrap();
    }
    let started = Instant::now();
    let serving = tokio::spawn(process.run(incoming, std::future::pending()));
    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_all(&api_versions_request(3, 7)).await.unwrap();
    let mut size = [0_u8; 4];
    client.read_exact(&mut size).await.unwrap();
    let mut frame = size.to_vec();
    frame.resize(4 + usize::try_from(i32::from_be_bytes(size)).unwrap(), 0);
    client.read_exact(&mut frame[4..]).await.unwrap();
    let waited = started.elapsed();
    assert_eq!(decode_answer(Bytes::from(frame), 3).0, 7);
    assert!(
        waited < Duration::from_secs(1),
        "a good client waited {waited:?} behind 30 resets"
    );
    serving.abort();
}
