//! A consumer client: it reads every partition of its topics with Fetch, one request at a time,
//! each from the position after what it read last, and now and then asks `ListOffsets`. It finds a
//! broker of its zone from Metadata and now and then uses another one for a while. Every call is
//! an event of the history.
mod member;

use super::broker::KAFKA_PORT;
use super::record::{Recorder, now_ms};
use super::{Consumer, broker_host};
use crate::history::{Answer, Event, Fetch, Fetched, FetchedBatch, Listed, Moment, Op};
use crate::rng::Rng;
use mds_kafka_broker_core::ids::NodeId;
use mds_kafka_protocol::fetch_request::{FetchPartition, FetchTopic};
use mds_kafka_protocol::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use mds_kafka_protocol::metadata_request::MetadataRequestTopic;
use mds_kafka_protocol::record::{Record, deflated};
use mds_kafka_protocol::{
    ApiKey, FetchRequest, Frame, Header, ListOffsetsRequest, MetadataRequest, Request,
};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::{sleep, timeout};
use turmoil::net::TcpStream;

/// The client numbers of consumers in the history start here.
const FIRST_CLIENT: usize = 200;

/// The client numbers of the fetches a consumer makes at the end of a partition without moving
/// its position start here.
const FIRST_PROBE_CLIENT: usize = 300;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// How long an answer is waited for before the connection is dropped.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(15);

/// How long a consumer that reads no answer stays so: longer than a broker takes to answer the
/// fetches it sent, and then waits for a client to take the bytes of an answer.
const STALL: Duration = Duration::from_secs(25);

/// How many fetches a consumer that reads no answer sends at most: more than the answers a
/// connection takes without being read, so that the broker's writes wait.
pub(super) const UNREAD_FETCHES: usize = 80;

/// The bytes each of those fetches asks for: more than a broker holds of answers.
pub(super) const UNREAD_BYTES: i32 = 40 * 1024;

/// How long one of those requests may take to be written.
const SEND_TIMEOUT: Duration = Duration::from_millis(500);

/// How many fetches in a row a consumer makes of a partition that keeps returning records, before
/// it goes on to the next.
const MOST_IN_A_ROW: u32 = 8;

/// The least time between two Metadata requests.
const METADATA_EVERY_MS: u64 = 1_000;

/// The pause after a retriable error or a lost connection.
const BACKOFF_MS: u64 = 200;

const METADATA_VERSION: i16 = 12;
const FIRST_BY_ID: i16 = 13;

const NONE: i16 = 0;
const OFFSET_OUT_OF_RANGE: i16 = 1;
const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const UNKNOWN_TOPIC_ID: i16 = 100;

/// The sizes a consumer asks for: the bytes of a whole answer and of one partition's.
const MAX_BYTES: [i32; 6] = [1, 100, 1_000, 10_000, 100_000, 52_428_800];
const PARTITION_MAX_BYTES: [i32; 5] = [1, 100, 1_000, 10_000, 1_048_576];

/// One consumer's run through its plan.
pub async fn run(plan: Consumer, seed: u64, recorder: Recorder) -> turmoil::Result {
    let name = match &plan.zone {
        Some(zone) => format!("k{},mds_az={zone}", plan.index),
        None => format!("k{}", plan.index),
    };
    let mut session = Session {
        rng: Rng::new(seed),
        recorder,
        name,
        conn: None,
        correlation: 0,
        known: Known::default(),
        positions: BTreeMap::new(),
        times: Vec::new(),
        elsewhere: None,
        turn: 0,
        streak: 0,
        probing: false,
        member: member::Member::default(),
        answer_within: ANSWER_TIMEOUT,
        plan,
    };
    if session.plan.group.is_some() {
        session.member_work().await;
    } else {
        session.work().await;
    }
    Ok(())
}

/// What Metadata said last about the topics of the consumer.
#[derive(Default)]
struct Known {
    /// The id and the partition count of each topic that exists.
    topics: BTreeMap<String, ([u8; 16], i32)>,
    /// The broker Metadata names for the partitions.
    leader: Option<NodeId>,
    brokers: Vec<NodeId>,
    asked_ms: Option<u64>,
}

struct Conn {
    broker: NodeId,
    stream: TcpStream,
}

struct Session {
    plan: Consumer,
    rng: Rng,
    recorder: Recorder,
    /// The client id it sends.
    name: String,
    conn: Option<Conn>,
    correlation: i32,
    known: Known,
    /// The offset of the next record to fetch of each partition.
    positions: BTreeMap<(String, i32), i64>,
    /// The timestamps of the batches it read.
    times: Vec<i64>,
    /// The broker the consumer fetches from for a while instead of the one Metadata names, and
    /// until when once it is connected to it.
    elsewhere: Option<(NodeId, u64, Option<u64>)>,
    /// Which partition it reads next.
    turn: usize,
    /// How many fetches in a row of the same partition returned records.
    streak: u32,
    /// Whether the call being made leaves the position as it is.
    probing: bool,
    /// What it holds as a member of a group.
    member: member::Member,
    /// How long an answer is waited for before the connection is dropped.
    answer_within: Duration,
}

impl Session {
    fn client(&self) -> usize {
        let first = if self.probing {
            FIRST_PROBE_CLIENT
        } else {
            FIRST_CLIENT
        };
        first + self.plan.index
    }

    async fn work(&mut self) {
        sleep(Duration::from_millis(
            self.plan.from_ms.saturating_sub(now_ms()),
        ))
        .await;
        let mut stalls = self.plan.stalls.clone();
        stalls.sort_unstable();
        let mut stalls = std::collections::VecDeque::from(stalls);
        loop {
            let now = now_ms();
            if now >= self.plan.until_ms {
                break;
            }
            if stalls.front().is_some_and(|at| *at <= now) {
                stalls.pop_front();
                self.stall().await;
                continue;
            }
            let wanted = self.target(now);
            if self.conn.as_ref().is_some_and(|c| c.broker != wanted) {
                self.conn = None;
            }
            if self.conn.is_none() && !self.connect().await {
                sleep(Duration::from_millis(BACKOFF_MS)).await;
                continue;
            }
            let due = self
                .known
                .asked_ms
                .is_none_or(|at| now >= at + METADATA_EVERY_MS);
            if due {
                self.metadata().await;
                continue;
            }
            let partitions = self.partitions();
            if partitions.is_empty() {
                sleep(Duration::from_millis(BACKOFF_MS)).await;
                self.known.asked_ms = None;
                continue;
            }
            let (topic, partition) = partitions[self.turn % partitions.len()].clone();
            if self.rng.percent(10) {
                self.turn += 1;
                self.list(&topic, partition).await;
            } else if self.fetch(&topic, partition, None).await && self.streak < MOST_IN_A_ROW {
                self.streak += 1;
            } else {
                self.streak = 0;
                self.turn += 1;
            }
        }
    }

    /// Every partition of the topics of the consumer that exist.
    fn partitions(&self) -> Vec<(String, i32)> {
        let topics = self.plan.topics.iter();
        let found = topics.filter_map(|name| Some((name, self.known.topics.get(name)?.1)));
        found
            .flat_map(|(name, count)| (0..count).map(move |p| (name.clone(), p)))
            .collect()
    }

    /// The broker to fetch from.
    fn target(&self, now: u64) -> NodeId {
        let elsewhere = (self.elsewhere).filter(|(_, _, until)| until.is_none_or(|u| now < u));
        elsewhere
            .map(|(node, _, _)| node)
            .or(self.known.leader)
            .or(self.plan.bootstrap.first().copied())
            .unwrap_or(NodeId(1))
    }

    /// Now and then, fetches from another broker for 1 to 3 s once connected to it.
    fn maybe_elsewhere(&mut self, from: NodeId, always: bool) {
        if !always && !self.rng.percent(self.plan.elsewhere) {
            return;
        }
        let known = self.known.brokers.iter().chain(&self.plan.bootstrap);
        let others: Vec<NodeId> = known
            .copied()
            .filter(|b| *b != from)
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        if others.is_empty() {
            return;
        }
        let to = *self.rng.pick(&others);
        self.elsewhere = Some((to, self.rng.range(1_000, 3_000), None));
        self.recorder.bump("consume.fetched_elsewhere");
    }

    async fn connect(&mut self) -> bool {
        let broker = self.target(now_ms());
        let connected = self.connect_to(broker).await;
        if !connected {
            self.maybe_elsewhere(broker, true);
        }
        connected
    }

    async fn connect_to(&mut self, broker: NodeId) -> bool {
        let connect = timeout(
            CONNECT_TIMEOUT,
            TcpStream::connect((broker_host(broker), KAFKA_PORT)),
        )
        .await;
        let Ok(Ok(stream)) = connect else {
            return false;
        };
        if let Some((node, lasts, until @ None)) = &mut self.elsewhere
            && *node == broker
        {
            *until = Some(now_ms() + *lasts);
        }
        self.conn = Some(Conn { broker, stream });
        self.known.asked_ms = None;
        true
    }

    /// Drops the connection, and now and then moves to another broker.
    fn lost(&mut self) {
        if let Some(conn) = self.conn.take() {
            self.maybe_elsewhere(conn.broker, false);
            self.recorder.bump("consume.connections_lost");
        }
    }

    /// Asks Metadata for the topics, and takes the partitions and ids it names. A topic whose id
    /// changed is read from its start again; one that is gone is not read.
    async fn metadata(&mut self) {
        self.known.asked_ms = Some(now_ms());
        let topics = self.plan.topics.iter().map(|name| {
            MetadataRequestTopic::default()
                .topic_id(Some([0; 16]))
                .name(Some(name.clone()))
        });
        let request = MetadataRequest::default()
            .topics(Some(topics.collect()))
            .allow_auto_topic_creation(Some(false))
            .include_cluster_authorized_operations(Some(false))
            .include_topic_authorized_operations(Some(false));
        let Ok(answer) = self.send(METADATA_VERSION, request).await else {
            return;
        };
        self.known.brokers = answer
            .brokers
            .iter()
            .flatten()
            .map(|b| NodeId(b.node_id))
            .collect();
        let mut leader = None;
        for topic in answer.topics.iter().flatten() {
            let Some(name) = topic.name.clone() else {
                continue;
            };
            let count = topic.partitions.as_ref().map_or(0, Vec::len);
            let id = topic.topic_id.unwrap_or_default();
            if topic.error_code != NONE || count == 0 {
                self.forget(&name);
                continue;
            }
            let count = i32::try_from(count).unwrap_or(0);
            let before = self.known.topics.get(&name).map(|(old, _)| *old);
            if before != Some(id) {
                self.forget(&name);
            }
            self.known.topics.insert(name, (id, count));
            let nodes = topic.partitions.iter().flatten().map(|p| p.leader_id);
            leader = leader.or(nodes.filter(|n| *n >= 0).map(NodeId).next());
        }
        self.known.leader = leader.or(self.known.leader);
    }

    /// A size to ask for: mostly `usual`, as a consumer with its settings left alone, and now and
    /// then one of `others`, small ones among them.
    fn size(&mut self, others: &[i32], usual: i32) -> i32 {
        if self.rng.percent(70) {
            usual
        } else {
            *self.rng.pick(others)
        }
    }

    /// Forgets a topic and where it was read to.
    fn forget(&mut self, name: &str) {
        if self.known.topics.remove(name).is_some() {
            self.recorder.bump("consume.topic_changed");
        }
        self.positions.retain(|(topic, _), _| topic != name);
    }

    /// Fetches from the position of the partition, or, for a probe, from `probe` and leaving the
    /// position as it is. Whether it returned records.
    async fn fetch(&mut self, topic: &str, partition: i32, probe: Option<i64>) -> bool {
        let Some(&(id, _)) = self.known.topics.get(topic) else {
            return false;
        };
        let version = i16::try_from(self.rng.range(4, 17)).unwrap_or(4);
        let by_id = version >= FIRST_BY_ID;
        let version = if by_id && id == [0; 16] { 12 } else { version };
        let offset = probe.unwrap_or_else(|| {
            let position = self.positions.get(&(topic.to_owned(), partition));
            position.copied().unwrap_or(0)
        });
        let min_bytes = if self.rng.percent(85) {
            1
        } else {
            i32::try_from(self.rng.range(1, 8_192)).unwrap_or(1)
        };
        let max_wait_ms = match self.rng.below(10) {
            0..4 => 0,
            4..7 => i32::try_from(self.rng.range(1, 100)).unwrap_or(1),
            _ => i32::try_from(self.rng.range(100, 500)).unwrap_or(100),
        };
        let asked = Fetch {
            version,
            topic: topic.to_owned(),
            topic_id: (version >= FIRST_BY_ID).then_some(id),
            partition,
            offset,
            max_wait_ms,
            min_bytes,
            max_bytes: self.size(&MAX_BYTES, 52_428_800),
            partition_max_bytes: self.size(&PARTITION_MAX_BYTES, 1_048_576),
        };
        self.probing = probe.is_some();
        let event = self.begin(Op::Fetch(asked.clone()));
        self.probing = false;
        let answer = self.send(version, fetch_request(&asked)).await;
        let answer = match answer {
            Ok(answer) => answer,
            Err(why) => {
                self.end(event, Answer::None(why));
                sleep(Duration::from_millis(BACKOFF_MS)).await;
                return false;
            }
        };
        let partition_answer = answer
            .responses
            .iter()
            .flatten()
            .flat_map(|t| t.partitions.iter().flatten())
            .next();
        let Some(data) = partition_answer else {
            self.end(
                event,
                Answer::None("an answer without the partition".to_owned()),
            );
            return false;
        };
        let top = answer.error_code.unwrap_or(NONE);
        let error_code = if top == NONE { data.error_code } else { top };
        let batches = data
            .records
            .iter()
            .flat_map(|frame| &frame.batches)
            .map(batch_answer)
            .collect();
        let fetched = Fetched {
            error_code,
            high_watermark: data.high_watermark,
            log_start: data.log_start_offset.unwrap_or(-1),
            batches,
        };
        let batches = fetched.batches.clone();
        let times: Vec<i64> = data
            .records
            .iter()
            .flat_map(|frame| &frame.batches)
            .map(|b| b.base_timestamp)
            .collect();
        self.end(event, Answer::Fetched(fetched));
        if probe.is_some() {
            return false;
        }
        self.after_fetch(topic, partition, error_code, &batches, times)
            .await;
        error_code == NONE && !batches.is_empty()
    }

    /// Moves the position to the end of what a fetch returned, or reacts to its error.
    async fn after_fetch(
        &mut self,
        topic: &str,
        partition: i32,
        error_code: i16,
        batches: &[FetchedBatch],
        times: Vec<i64>,
    ) {
        match error_code {
            NONE => {
                if let Some(last) = batches.last() {
                    let next = last.base_offset + i64::from(last.records);
                    self.positions.insert((topic.to_owned(), partition), next);
                    self.times.extend(times);
                    self.recorder.bump("consume.fetched_batches");
                }
            }
            OFFSET_OUT_OF_RANGE => {
                self.recorder.bump("consume.out_of_range");
                if let Some(offset) = self.list_at(topic, partition, Moment::Earliest).await {
                    self.positions.insert((topic.to_owned(), partition), offset);
                }
            }
            UNKNOWN_TOPIC_OR_PARTITION | UNKNOWN_TOPIC_ID => {
                self.known.asked_ms = None;
                sleep(Duration::from_millis(BACKOFF_MS)).await;
            }
            _ => {
                self.recorder.bump("consume.fetch_errors");
                if let Some(from) = self.conn.as_ref().map(|c| c.broker) {
                    self.maybe_elsewhere(from, false);
                }
                sleep(Duration::from_millis(BACKOFF_MS)).await;
            }
        }
    }

    /// A `ListOffsets` call for a time of the partition: the earliest, the latest, or that of a
    /// record the consumer read.
    async fn list(&mut self, topic: &str, partition: i32) {
        let moment = match self.rng.below(10) {
            0..3 => Moment::Earliest,
            3..7 => Moment::Latest,
            _ => self
                .times
                .last()
                .copied()
                .map_or(Moment::Latest, Moment::At),
        };
        let latest = self.list_at(topic, partition, moment).await;
        if let (Moment::Latest, Some(offset)) = (moment, latest)
            && self.rng.percent(50)
        {
            self.recorder.bump("consume.probed_the_end");
            let past = if self.rng.percent(50) {
                0
            } else {
                i64::try_from(self.rng.range(1, 3)).unwrap_or(1)
            };
            let _ = self.fetch(topic, partition, Some(offset + past)).await;
        }
    }

    /// The offset a `ListOffsets` call answers, if it answers one.
    async fn list_at(&mut self, topic: &str, partition: i32, moment: Moment) -> Option<i64> {
        let timed = matches!(moment, Moment::At(_));
        let version = i16::try_from(self.rng.range(u64::from(timed), 9)).unwrap_or(1);
        let op = Op::ListOffsets {
            version,
            topic: topic.to_owned(),
            partition,
            moment,
        };
        let event = self.begin(op);
        let timestamp = match moment {
            Moment::Earliest => -2,
            Moment::Latest => -1,
            Moment::At(at) => at,
        };
        let mut ask = ListOffsetsPartition::default();
        ask.partition_index = partition;
        ask.current_leader_epoch = Some(-1);
        ask.timestamp = timestamp;
        ask.max_num_offsets = Some(1);
        let mut named = ListOffsetsTopic::default();
        topic.clone_into(&mut named.name);
        named.partitions = Some(vec![ask]);
        let mut request = ListOffsetsRequest::default().topics(Some(vec![named]));
        request.replica_id = -1;
        request.isolation_level = Some(0);
        let answer = match self.send(version, request).await {
            Ok(answer) => answer,
            Err(why) => {
                self.end(event, Answer::None(why));
                return None;
            }
        };
        let found = answer
            .topics
            .iter()
            .flatten()
            .flat_map(|t| t.partitions.iter().flatten())
            .next();
        let Some(found) = found else {
            self.end(
                event,
                Answer::None("an answer without the partition".to_owned()),
            );
            return None;
        };
        let offset = found.offset.or_else(|| {
            let old = found.old_style_offsets.as_ref();
            old.map(|o| o.first().copied().unwrap_or(-1))
        });
        let listed = Listed {
            error_code: found.error_code,
            offset: offset.unwrap_or(-1),
            timestamp: found.timestamp.unwrap_or(-1),
        };
        self.end(event, Answer::Listed(listed));
        (found.error_code == NONE).then_some(offset).flatten()
    }

    /// Reads no answer for 12 s after sending some fetches, until the broker has closed the
    /// connection, then drops it.
    async fn stall(&mut self) {
        let known = self.plan.topics.iter().find_map(|name| {
            let (_, count) = self.known.topics.get(name)?;
            (*count > 0).then(|| (name.clone(), 0))
        });
        let (Some((topic, partition)), Some(conn)) = (known, &mut self.conn) else {
            return;
        };
        self.recorder.bump("consume.stalled_reading");
        let broker = conn.broker;
        let mut events = Vec::new();
        for _ in 0..UNREAD_FETCHES {
            let asked = Fetch {
                version: 12,
                topic: topic.clone(),
                topic_id: None,
                partition,
                offset: 0,
                max_wait_ms: 0,
                min_bytes: 1,
                max_bytes: UNREAD_BYTES,
                partition_max_bytes: UNREAD_BYTES,
            };
            self.correlation += 1;
            let header = Header::Request {
                api_key: FetchRequest::KEY,
                api_version: 12,
                correlation_id: self.correlation,
                client_id: Some(self.name.clone()),
            };
            let Ok(frame) = Frame::request(header, fetch_request(&asked).into()) else {
                break;
            };
            let Some(conn) = &mut self.conn else { break };
            let sent = timeout(SEND_TIMEOUT, conn.stream.write_all(&frame)).await;
            if !matches!(sent, Ok(Ok(()))) {
                break;
            }
            events.push(self.begin_at(broker, Op::Fetch(asked)));
        }
        sleep(STALL).await;
        if let Some(conn) = &mut self.conn {
            let closed = Self::drain(&mut conn.stream).await;
            if closed {
                self.recorder.bump("consume.closed_by_broker");
            }
        }
        for event in events {
            self.end(event, Answer::None("the consumer did not read".to_owned()));
        }
        self.conn = None;
    }

    /// Reads what is left of a connection; whether it ended.
    async fn drain(stream: &mut TcpStream) -> bool {
        let mut buffer = [0; 4096];
        loop {
            match timeout(Duration::from_secs(1), stream.read(&mut buffer)).await {
                Ok(Ok(0) | Err(_)) => return true,
                Ok(Ok(_)) => {}
                Err(_) => return false,
            }
        }
    }

    /// Notes a call as sent now, without an answer yet. Its index among the events.
    fn begin(&self, op: Op) -> usize {
        let broker = self.conn.as_ref().map_or(NodeId(-1), |c| c.broker);
        self.begin_at(broker, op)
    }

    fn begin_at(&self, broker: NodeId, op: Op) -> usize {
        let event = Event {
            client: self.client(),
            broker,
            run: None,
            zone: self.plan.zone.clone(),
            start_ms: now_ms(),
            end_ms: u64::MAX,
            op,
            answer: Answer::None("still waiting".to_owned()),
        };
        let mut records = self.recorder.lock();
        records.events.push(event);
        records.events.len() - 1
    }

    /// Notes the answer of event `at`, and the run that served its connection.
    fn end(&mut self, at: usize, answer: Answer) {
        let local = self.conn.as_ref().and_then(|c| c.stream.local_addr().ok());
        let mut records = self.recorder.lock();
        let host = broker_host(records.events[at].broker);
        let run = local.and_then(|addr| records.connections.get(&(host, addr)).copied());
        let answered = !matches!(answer, Answer::None(_));
        let event = &mut records.events[at];
        (event.answer, event.end_ms) = (answer, now_ms());
        if answered {
            event.run = run;
        }
    }

    /// Writes a request frame and reads its answer frame. A request that fails drops the
    /// connection.
    async fn send<Q: Request>(&mut self, version: i16, request: Q) -> Result<Q::Response, String> {
        self.send_within(self.answer_within, version, request).await
    }

    /// Like [`Self::send`], with `limit` as the time the answer may take.
    async fn send_within<Q: Request>(
        &mut self,
        limit: Duration,
        version: i16,
        request: Q,
    ) -> Result<Q::Response, String> {
        self.correlation += 1;
        let header = Header::Request {
            api_key: Q::KEY,
            api_version: version,
            correlation_id: self.correlation,
            client_id: Some(self.name.clone()),
        };
        let frame = Frame::request(header, request.into()).map_err(|e| format!("encode: {e}"))?;
        let Some(conn) = &mut self.conn else {
            return Err("no connection".to_owned());
        };
        let exchange = async {
            conn.stream.write_all(&frame).await?;
            let size = conn.stream.read_i32().await?;
            let mut bytes = size.to_be_bytes().to_vec();
            bytes.resize(4 + usize::try_from(size).unwrap_or(0), 0);
            conn.stream.read_exact(&mut bytes[4..]).await?;
            Ok::<_, std::io::Error>(bytes)
        };
        let bytes = match timeout(limit, exchange).await {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(error)) => {
                self.lost();
                return Err(format!("connection: {error}"));
            }
            Err(_) => {
                self.lost();
                return Err("timed out".to_owned());
            }
        };
        let answer = Frame::response_from_bytes(&bytes[..], <Q::Response as ApiKey>::KEY, version)
            .map_err(|e| format!("decode: {e}"))?;
        Q::Response::try_from(answer.body).map_err(|_| "another kind of answer".to_owned())
    }
}

/// The request for one partition of a topic, by its id from version 13 and by its name before.
pub(super) fn fetch_request(asked: &Fetch) -> FetchRequest {
    let mut partition = FetchPartition::default();
    partition.partition = asked.partition;
    partition.current_leader_epoch = Some(-1);
    partition.fetch_offset = asked.offset;
    partition.last_fetched_epoch = Some(-1);
    partition.log_start_offset = Some(-1);
    partition.partition_max_bytes = asked.partition_max_bytes;
    partition.replica_directory_id = Some([0; 16]);
    let mut topic = FetchTopic::default();
    topic.topic = Some(asked.topic.clone());
    topic.topic_id = Some(asked.topic_id.unwrap_or([0; 16]));
    topic.partitions = Some(vec![partition]);
    let mut request = FetchRequest::default().topics(Some(vec![topic]));
    request.replica_id = Some(-1);
    request.max_wait_ms = asked.max_wait_ms;
    request.min_bytes = asked.min_bytes;
    request.max_bytes = Some(asked.max_bytes);
    request.isolation_level = Some(0);
    request.session_id = Some(0);
    request.session_epoch = Some(-1);
    request.forgotten_topics_data = Some(Vec::new());
    request.rack_id = Some(String::new());
    request
}

/// A batch of an answer: where it starts, its CRC and whether that holds, and the tag of each of
/// its records.
fn batch_answer(batch: &deflated::Batch) -> FetchedBatch {
    let records = Vec::<Record>::try_from(batch).unwrap_or_default();
    FetchedBatch {
        base_offset: batch.base_offset,
        records: batch.record_count,
        crc: batch.crc,
        crc_holds: batch.computed_crc() == batch.crc,
        tags: records.iter().filter_map(tag).collect(),
    }
}

/// The tag a record carries: the first 8 bytes of its value.
fn tag(record: &Record) -> Option<u64> {
    let value = record.value.as_ref()?;
    Some(u64::from_be_bytes(value.get(..8)?.try_into().ok()?))
}
