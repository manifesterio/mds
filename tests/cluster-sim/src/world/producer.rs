//! A producer client that behaves as the Java client does. It makes batches as its plan says,
//! numbers those of an idempotent producer without gaps, and sends each in a Produce request of
//! its own, at most 5 requests waiting for answers on its one connection. A batch is sent again
//! with the same bytes after a retriable error or a lost connection, to the broker Metadata names
//! or, now and then, to another broker for a while, until it is answered or 2 minutes have passed
//! since it was first sent. Every record carries the tag of its batch. Each send is an event of
//! the history.
use super::broker::KAFKA_PORT;
use super::consumer::{UNREAD_BYTES, UNREAD_FETCHES, fetch_request};
use super::record::{Recorder, now_ms};
use super::{Planned, Producer, REQUEST_MEMORY, Stall, broker_host};
use crate::history::{Answer, Event, Fetch, Op, SentBatch};
use crate::rng::Rng;
use bytes::Bytes;
use futures::future::join_all;
use mds_kafka_broker_core::batch::Sequenced;
use mds_kafka_broker_core::ids::{NodeId, ProducerId};
use mds_kafka_protocol::metadata_request::MetadataRequestTopic;
use mds_kafka_protocol::produce_request::{PartitionProduceData, TopicProduceData};
use mds_kafka_protocol::record::{Record, deflated, inflated};
use mds_kafka_protocol::{
    ApiKey, FetchRequest, Frame, Header, InitProducerIdRequest, MetadataRequest, MetadataResponse,
    ProduceRequest, Request,
};
use pulicat_server_sim::harness::EPOCH_MS;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use turmoil::net::TcpStream;
use turmoil::net::tcp::OwnedWriteHalf;

/// The most requests waiting for an answer on a connection, as `max.in.flight.requests.per.
/// connection`.
const IN_FLIGHT: usize = 5;

/// How long a batch is sent again before it is given up, as `delivery.timeout.ms`.
const GIVE_UP_MS: u64 = 120_000;

/// The timeout each Produce carries.
const REQUEST_TIMEOUT_MS: i32 = 5_000;

/// How long an answer is waited for before the connection is dropped, as `request.timeout.ms`.
const ANSWER_TIMEOUT_MS: u64 = 10_000;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// The pause before a batch is sent again, doubled each time up to the most.
const BACKOFF_MS: u64 = 100;
const MOST_BACKOFF_MS: u64 = 1_000;

/// How long a batch waits for Metadata to name its topic before it is dropped unsent.
const TOPIC_WAIT_MS: u64 = 5_000;

/// The least time between two Metadata requests.
const METADATA_EVERY_MS: u64 = 500;

/// How long a producer misbehaves: longer than a broker waits for a request or an answer.
const STALL: Duration = Duration::from_secs(12);

/// How long it keeps a gate of the brokers closed: less than the other requests that the
/// broker gets meanwhile wait for an answer.
const FILLED: Duration = Duration::from_secs(4);

/// The client numbers of producers in the history start here.
const FIRST_CLIENT: usize = 100;

const PRODUCE_VERSION: i16 = 11;
const METADATA_VERSION: i16 = 12;
const INIT_VERSION: i16 = 5;

const NONE: i16 = 0;
const OUT_OF_ORDER_SEQUENCE_NUMBER: i16 = 45;
const DUPLICATE_SEQUENCE_NUMBER: i16 = 46;
/// `UNKNOWN_TOPIC_OR_PARTITION`, `LEADER_NOT_AVAILABLE`, `NOT_LEADER_OR_FOLLOWER`,
/// `REQUEST_TIMED_OUT`, `NETWORK_EXCEPTION`, `NOT_ENOUGH_REPLICAS`,
/// `NOT_ENOUGH_REPLICAS_AFTER_APPEND` and `KAFKA_STORAGE_ERROR`: the Java client sends the batch
/// again.
const RETRIABLE: [i16; 8] = [3, 5, 6, 7, 13, 19, 20, 56];
/// The codes after which the client asks for Metadata again.
const STALE_METADATA: [i16; 3] = [3, 5, 6];

/// One producer's run through its plan.
pub async fn run(producer: Producer, seed: u64, recorder: Recorder) -> turmoil::Result {
    let client_id = match &producer.zone {
        Some(zone) => format!("p{},mds_az={zone}", producer.index),
        None => format!("p{}", producer.index),
    };
    let mut client = Client {
        rng: Rng::new(seed),
        recorder,
        name: client_id,
        batches: Vec::new(),
        unmade: VecDeque::new(),
        pending: BTreeSet::new(),
        known: Known::default(),
        metadata: Wanted::Now,
        id: None,
        asking_id: false,
        sequences: BTreeMap::new(),
        stored: None,
        conn: None,
        elsewhere: None,
        correlation: 0,
        next_tag: 0,
        plan: producer,
    };
    client.work().await;
    Ok(())
}

/// A batch the producer made: its partition, and its bytes once it was first sent.
struct Batch {
    topic: String,
    partition: i32,
    records: u32,
    value_bytes: u32,
    tag: u64,
    made: Option<Made>,
    sends: u32,
    /// Not sent again before this time.
    ready_ms: u64,
    done: bool,
    /// Sent with its current tag and waiting for an answer.
    flying: bool,
}

/// The bytes of a batch, made when it is first sent.
struct Made {
    records: deflated::Frame,
    sequenced: Option<Sequenced>,
    first_ms: u64,
}

/// What Metadata said last.
#[derive(Default)]
struct Known {
    brokers: Vec<NodeId>,
    /// The broker Metadata names for the producer's partitions.
    leader: Option<NodeId>,
    partitions: BTreeMap<String, i32>,
    asked_ms: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Wanted {
    No,
    Now,
    Asked,
}

/// A request waiting for its answer.
enum Call {
    Produce {
        batch: usize,
        tag: u64,
        event: usize,
    },
    Metadata,
    InitProducerId {
        event: usize,
    },
}

struct Waiting {
    correlation: i32,
    sent_ms: u64,
    call: Call,
}

/// The connection to one broker: its writing half, the frames its reader reads, and the requests
/// waiting for an answer, in the order sent.
struct Conn {
    broker: NodeId,
    write: OwnedWriteHalf,
    frames: mpsc::UnboundedReceiver<Result<Vec<u8>, String>>,
    reader: JoinHandle<()>,
    waiting: VecDeque<Waiting>,
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

struct Client {
    plan: Producer,
    rng: Rng,
    recorder: Recorder,
    /// The client id it sends: its name, and its zone if it names one.
    name: String,
    batches: Vec<Batch>,
    /// Batches whose topic Metadata has not named yet.
    unmade: VecDeque<Planned>,
    /// Batches to send, by their index: ascending is the order they were made.
    pending: BTreeSet<usize>,
    known: Known,
    metadata: Wanted,
    /// The producer id and epoch of an idempotent producer.
    id: Option<(i64, i16)>,
    asking_id: bool,
    /// The next sequence of each partition.
    sequences: BTreeMap<(String, i32), i32>,
    /// The topic, the partition and the offset of the batch it stored last.
    stored: Option<(String, i32, i64)>,
    conn: Option<Conn>,
    /// The broker the producer sends to for a while instead of the one Metadata names: for how
    /// long, and until when once it is connected to it.
    elsewhere: Option<(NodeId, u64, Option<u64>)>,
    correlation: i32,
    next_tag: u64,
}

impl Client {
    fn client(&self) -> usize {
        FIRST_CLIENT + self.plan.index
    }

    fn tag(&mut self) -> u64 {
        self.next_tag += 1;
        (u64::try_from(self.client()).unwrap_or(0) << 32) | self.next_tag
    }

    async fn work(&mut self) {
        let mut planned: VecDeque<Planned> = self.plan.batches.clone().into();
        let mut stalls: VecDeque<(u64, Stall)> = self.plan.stalls.clone().into();
        loop {
            let now = now_ms();
            if now >= self.plan.until_ms {
                break;
            }
            if let Some(&(at, stall)) = stalls.front()
                && at <= now
            {
                stalls.pop_front();
                self.stall(stall).await;
                continue;
            }
            while planned.front().is_some_and(|p| p.at_ms <= now) {
                self.unmade.extend(planned.pop_front());
            }
            self.make(now);
            self.give_up(now);
            if self.conn.is_none() && !self.connect().await {
                sleep(Duration::from_millis(BACKOFF_MS)).await;
                continue;
            }
            self.send(now).await;
            let wake = self.wake(
                now,
                planned.front().map(|p| p.at_ms),
                stalls.front().map(|s| s.0),
            );
            self.answer_or_wait(wake).await;
        }
        while self.conn.as_ref().is_some_and(|c| !c.waiting.is_empty()) {
            let wake = now_ms() + BACKOFF_MS;
            self.answer_or_wait(wake).await;
        }
    }

    /// Gives each batch whose time came its partition, once Metadata names its topic; drops one
    /// whose topic it has not named in a while.
    fn make(&mut self, now: u64) {
        let mut unmade = VecDeque::new();
        while let Some(planned) = self.unmade.pop_front() {
            let Some(&partitions) = self.known.partitions.get(&planned.topic) else {
                if now < planned.at_ms + TOPIC_WAIT_MS {
                    self.metadata = self.metadata.max_wanted();
                    unmade.push_back(planned);
                } else {
                    self.recorder.bump("produce.no_topic");
                }
                continue;
            };
            let partition =
                i32::try_from(planned.key % u32::try_from(partitions).unwrap_or(1).max(1))
                    .unwrap_or(0);
            let tag = self.tag();
            self.pending.insert(self.batches.len());
            self.batches.push(Batch {
                topic: planned.topic,
                partition,
                records: planned.records.max(1),
                value_bytes: planned.value_bytes,
                tag,
                made: None,
                sends: 0,
                ready_ms: now,
                done: false,
                flying: false,
            });
        }
        self.unmade = unmade;
    }

    /// Gives up each batch first sent 2 minutes ago; an idempotent producer then starts again.
    fn give_up(&mut self, now: u64) {
        let old = self.batches.iter().position(|b| {
            !b.done
                && b.made
                    .as_ref()
                    .is_some_and(|m| now >= m.first_ms + GIVE_UP_MS)
        });
        if let Some(i) = old {
            self.recorder.bump("produce.given_up");
            self.failed(i);
        }
    }

    /// Ends batch `i` without an answer that stores it.
    fn failed(&mut self, i: usize) {
        self.batches[i].done = true;
        self.pending.remove(&i);
        if self.plan.idempotent {
            self.start_again();
        }
    }

    /// A new producer id, and new tags and sequences for every batch not done: what the old id
    /// sent may or may not be stored.
    fn start_again(&mut self) {
        self.recorder.bump("produce.started_again");
        self.id = None;
        self.sequences.clear();
        for i in 0..self.batches.len() {
            if self.batches[i].done {
                continue;
            }
            let tag = self.tag();
            let batch = &mut self.batches[i];
            (batch.tag, batch.made, batch.flying) = (tag, None, false);
            self.pending.insert(i);
        }
    }

    /// The broker to send to.
    fn target(&self, now: u64) -> NodeId {
        let elsewhere = (self.elsewhere).filter(|(_, _, until)| until.is_none_or(|u| now < u));
        elsewhere
            .map(|(node, _, _)| node)
            .or(self.known.leader)
            .or(self.plan.bootstrap.first().copied())
            .unwrap_or(NodeId(1))
    }

    /// Now and then, sends to another broker for 1 to 3 s once connected to it.
    fn maybe_elsewhere(&mut self, from: NodeId, always: bool) {
        if !always && !self.rng.percent(self.plan.elsewhere) {
            return;
        }
        let known = self.known.brokers.iter().chain(&self.plan.bootstrap);
        let others: BTreeSet<NodeId> = known.copied().filter(|b| *b != from).collect();
        let others: Vec<NodeId> = others.into_iter().collect();
        if others.is_empty() {
            return;
        }
        let to = *self.rng.pick(&others);
        self.elsewhere = Some((to, self.rng.range(1_000, 3_000), None));
        self.recorder.bump("produce.sent_elsewhere");
    }

    async fn connect(&mut self) -> bool {
        let broker = self.target(now_ms());
        let host = broker_host(broker);
        let connect = timeout(CONNECT_TIMEOUT, TcpStream::connect((host, KAFKA_PORT))).await;
        let Ok(Ok(stream)) = connect else {
            self.maybe_elsewhere(broker, true);
            return false;
        };
        let (mut read, write) = stream.into_split();
        let (frames, received) = mpsc::unbounded_channel();
        let reader = tokio::spawn(async move {
            loop {
                let frame = async {
                    let size = read.read_i32().await?;
                    let mut bytes = size.to_be_bytes().to_vec();
                    bytes.resize(4 + usize::try_from(size).unwrap_or(0), 0);
                    read.read_exact(&mut bytes[4..]).await?;
                    Ok::<_, std::io::Error>(bytes)
                };
                let frame = frame.await.map_err(|e| format!("connection: {e}"));
                let end = frame.is_err();
                if frames.send(frame).is_err() || end {
                    return;
                }
            }
        });
        if let Some((node, lasts, until @ None)) = &mut self.elsewhere
            && *node == broker
        {
            *until = Some(now_ms() + *lasts);
        }
        self.conn = Some(Conn {
            broker,
            write,
            frames: received,
            reader,
            waiting: VecDeque::new(),
        });
        self.metadata = self.metadata.max_wanted();
        true
    }

    /// Sends what is due on the connection: Metadata, a producer id, and batches, while fewer
    /// than 5 requests wait. Stops sending once the connection is no longer to the broker to
    /// send to, and drops it once nothing waits on it.
    async fn send(&mut self, now: u64) {
        let Some(conn) = &self.conn else { return };
        if conn.broker != self.target(now) {
            if conn.waiting.is_empty() {
                self.conn = None;
            }
            return;
        }
        let due = |metadata: Wanted, known: &Known| {
            metadata == Wanted::Now
                && known
                    .asked_ms
                    .is_none_or(|at| now >= at + METADATA_EVERY_MS)
        };
        if due(self.metadata, &self.known) && self.room() {
            self.metadata = Wanted::Asked;
            self.known.asked_ms = Some(now);
            let names = self
                .plan
                .batches
                .iter()
                .map(|b| b.topic.clone())
                .collect::<BTreeSet<_>>();
            let topics = names.into_iter().map(|name| {
                MetadataRequestTopic::default()
                    .topic_id(Some([0; 16]))
                    .name(Some(name))
            });
            let request = MetadataRequest::default()
                .topics(Some(topics.collect()))
                .allow_auto_topic_creation(Some(false))
                .include_cluster_authorized_operations(Some(false))
                .include_topic_authorized_operations(Some(false));
            self.request(request, METADATA_VERSION, Some(Call::Metadata))
                .await;
        }
        if self.plan.idempotent && self.id.is_none() {
            if !self.asking_id && self.room() {
                self.asking_id = true;
                let event = self.event(Op::InitProducerId, now);
                let mut request = InitProducerIdRequest::default();
                (request.producer_id, request.producer_epoch) = (Some(-1), Some(-1));
                let call = Call::InitProducerId { event };
                self.request(request, INIT_VERSION, Some(call)).await;
            }
            return;
        }
        // A batch sent again waits until no earlier batch of its partition waits for an answer,
        // and a batch waits for every earlier one of its partition to be sent, as in the Java
        // client.
        let mut first_flying: BTreeMap<(String, i32), usize> = BTreeMap::new();
        for (i, batch) in self.batches.iter().enumerate().filter(|(_, b)| b.flying) {
            first_flying
                .entry((batch.topic.clone(), batch.partition))
                .or_insert(i);
        }
        let mut blocked = BTreeSet::new();
        let pending: Vec<usize> = self.pending.iter().copied().collect();
        for i in pending {
            if !self.room() || self.conn.is_none() {
                return;
            }
            let batch = &self.batches[i];
            let at = (batch.topic.clone(), batch.partition);
            let behind = batch.sends > 0 && first_flying.get(&at).is_some_and(|&f| f < i);
            if batch.ready_ms > now || behind || blocked.contains(&at) {
                blocked.insert(at);
                continue;
            }
            self.produce(i, now).await;
            first_flying.entry(at).or_insert(i);
        }
    }

    fn room(&self) -> bool {
        self.conn
            .as_ref()
            .is_some_and(|c| c.waiting.len() < IN_FLIGHT)
    }

    /// Sends batch `i`, making its bytes first if it was never sent.
    async fn produce(&mut self, i: usize, now: u64) {
        if self.batches[i].made.is_none() {
            let sequenced = self.id.map(|(producer, epoch)| {
                let batch = &self.batches[i];
                let next = self
                    .sequences
                    .entry((batch.topic.clone(), batch.partition))
                    .or_insert(0);
                let first_seq = *next;
                let records = i32::try_from(batch.records).unwrap_or(1);
                *next = next.wrapping_add(records) & i32::MAX;
                Sequenced {
                    producer: ProducerId(producer),
                    epoch,
                    first_seq,
                    last_seq: first_seq.wrapping_add(records - 1),
                }
            });
            let batch = &self.batches[i];
            let records = batch_of(batch.tag, batch.records, batch.value_bytes, sequenced);
            self.batches[i].made = Some(Made {
                records,
                sequenced,
                first_ms: now,
            });
        }
        let batch = &self.batches[i];
        let Some(made) = &batch.made else { return };
        let sent = SentBatch {
            tag: batch.tag,
            records: batch.records,
            sequenced: made.sequenced,
        };
        let data = PartitionProduceData::default()
            .index(batch.partition)
            .records(Some(made.records.clone()));
        let topic = TopicProduceData::default()
            .name(batch.topic.clone())
            .partition_data(Some(vec![data]));
        let mut request = ProduceRequest::default().topic_data(Some(vec![topic]));
        (request.acks, request.timeout_ms) = (self.plan.acks, REQUEST_TIMEOUT_MS);
        let op = Op::Produce {
            topic: batch.topic.clone(),
            partition: batch.partition,
            acks: self.plan.acks,
            batch: sent,
        };
        let tag = batch.tag;
        let event = self.event(op, now);
        self.pending.remove(&i);
        self.batches[i].sends += 1;
        if self.batches[i].sends > 1 {
            self.recorder.bump("produce.sent_again");
        }
        if self.plan.acks == 0 {
            self.end(event, Answer::None("no answer with acks 0".to_owned()));
            self.batches[i].done = true;
            self.request(request, PRODUCE_VERSION, None).await;
            return;
        }
        self.batches[i].flying = true;
        let call = Call::Produce {
            batch: i,
            tag,
            event,
        };
        self.request(request, PRODUCE_VERSION, Some(call)).await;
    }

    /// Notes a call as sent now, without an answer yet. Its index among the events.
    fn event(&self, op: Op, now: u64) -> usize {
        let broker = self.conn.as_ref().map_or(NodeId(-1), |c| c.broker);
        let event = Event {
            client: self.client(),
            broker,
            run: None,
            zone: self.plan.zone.clone(),
            start_ms: now,
            end_ms: u64::MAX,
            op,
            answer: Answer::None("still waiting".to_owned()),
        };
        let mut records = self.recorder.lock();
        records.events.push(event);
        records.events.len() - 1
    }

    /// Notes the answer of event `at`, and the run that served its connection.
    fn end(&self, at: usize, answer: Answer) {
        let local = self.conn.as_ref().and_then(|c| c.write.local_addr().ok());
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

    /// Writes a request on the connection, and notes `call` as waiting for its answer; a request
    /// without one is not answered.
    async fn request<Q: Request>(&mut self, request: Q, version: i16, call: Option<Call>) {
        self.correlation += 1;
        let header = Header::Request {
            api_key: Q::KEY,
            api_version: version,
            correlation_id: self.correlation,
            client_id: Some(self.name.clone()),
        };
        let Ok(frame) = Frame::request(header, request.into()) else {
            return;
        };
        let Some(conn) = &mut self.conn else { return };
        if let Some(call) = call {
            conn.waiting.push_back(Waiting {
                correlation: self.correlation,
                sent_ms: now_ms(),
                call,
            });
        }
        if let Err(error) = conn.write.write_all(&frame).await {
            self.lost(&format!("connection: {error}"));
        }
    }

    /// The next moment something is due: a planned batch, a batch to send again, a stall, or the
    /// end of the wait for the oldest answer.
    fn wake(&self, now: u64, planned: Option<u64>, stall: Option<u64>) -> u64 {
        let retry = (self.pending.iter())
            .map(|&i| self.batches[i].ready_ms)
            .filter(|ready| *ready > now);
        let answer = self
            .conn
            .as_ref()
            .and_then(|c| c.waiting.front())
            .map(|w| w.sent_ms + ANSWER_TIMEOUT_MS);
        let unmade = (!self.unmade.is_empty()).then_some(now + METADATA_EVERY_MS);
        let soonest = retry
            .chain(planned)
            .chain(stall)
            .chain(answer)
            .chain(unmade)
            .chain([self.plan.until_ms, now + MOST_BACKOFF_MS])
            .min()
            .unwrap_or(now + 1);
        soonest.max(now + 1)
    }

    /// Handles the next answer, or waits until `wake`. Drops the connection when its oldest
    /// request waited too long.
    async fn answer_or_wait(&mut self, wake: u64) {
        let now = now_ms();
        let Some(conn) = &mut self.conn else {
            sleep(Duration::from_millis(wake.saturating_sub(now))).await;
            return;
        };
        if conn
            .waiting
            .front()
            .is_some_and(|w| now >= w.sent_ms + ANSWER_TIMEOUT_MS)
        {
            self.lost("timed out");
            return;
        }
        let wait = Duration::from_millis(wake.saturating_sub(now));
        let frame = tokio::select! {
            frame = conn.frames.recv() => frame,
            () = sleep(wait) => return,
        };
        match frame {
            Some(Ok(frame)) => self.answered(&frame),
            Some(Err(error)) => self.lost(&error),
            None => self.lost("connection: closed"),
        }
    }

    /// Handles the answer `frame` to the oldest request waiting.
    fn answered(&mut self, frame: &[u8]) {
        let Some(waiting) = self.conn.as_mut().and_then(|c| c.waiting.pop_front()) else {
            return;
        };
        let correlation = i32::from_be_bytes(
            frame
                .get(4..8)
                .and_then(|b| b.try_into().ok())
                .unwrap_or_default(),
        );
        if correlation != waiting.correlation {
            self.lost(&format!(
                "an answer to {correlation}, not {}",
                waiting.correlation
            ));
            return;
        }
        match waiting.call {
            Call::Metadata => {
                self.metadata = Wanted::No;
                if let Ok(answer) = decode::<MetadataRequest>(frame, METADATA_VERSION) {
                    self.learn(&answer);
                }
            }
            Call::InitProducerId { event } => {
                self.asking_id = false;
                let answer = decode::<InitProducerIdRequest>(frame, INIT_VERSION);
                let Ok(answer) = answer else {
                    self.end(
                        event,
                        Answer::None("an answer that does not decode".to_owned()),
                    );
                    return;
                };
                self.end(
                    event,
                    Answer::ProducerId {
                        error_code: answer.error_code,
                        producer_id: answer.producer_id,
                    },
                );
                if answer.error_code == NONE {
                    self.id = Some((answer.producer_id, answer.producer_epoch));
                }
            }
            Call::Produce { batch, tag, event } => {
                let answer = decode::<ProduceRequest>(frame, PRODUCE_VERSION).ok();
                let partition = answer
                    .iter()
                    .flat_map(|a| a.responses.iter().flatten())
                    .flat_map(|t| t.partition_responses.iter().flatten())
                    .next();
                let Some(partition) = partition else {
                    self.end(
                        event,
                        Answer::None("an answer without the partition".to_owned()),
                    );
                    self.retry(batch, tag);
                    return;
                };
                let (error_code, base_offset) = (partition.error_code, partition.base_offset);
                self.end(
                    event,
                    Answer::Produced {
                        error_code,
                        base_offset,
                    },
                );
                if error_code == NONE {
                    let Batch {
                        topic, partition, ..
                    } = &self.batches[batch];
                    self.stored = Some((topic.clone(), *partition, base_offset));
                }
                if self.batches[batch].tag == tag {
                    self.batches[batch].flying = false;
                    self.produced(batch, error_code);
                }
            }
        }
    }

    /// What follows the answer `error_code` to batch `i`.
    fn produced(&mut self, i: usize, error_code: i16) {
        let earlier_open = || {
            let (topic, partition) = (&self.batches[i].topic, self.batches[i].partition);
            self.batches[..i]
                .iter()
                .any(|b| !b.done && b.topic == *topic && b.partition == partition)
        };
        match error_code {
            NONE | DUPLICATE_SEQUENCE_NUMBER => self.batches[i].done = true,
            OUT_OF_ORDER_SEQUENCE_NUMBER if earlier_open() => {
                let tag = self.batches[i].tag;
                self.retry(i, tag);
            }
            code if RETRIABLE.contains(&code) => {
                if STALE_METADATA.contains(&code) {
                    self.metadata = self.metadata.max_wanted();
                }
                if let Some(from) = self.conn.as_ref().map(|c| c.broker) {
                    self.maybe_elsewhere(from, false);
                }
                let tag = self.batches[i].tag;
                self.retry(i, tag);
            }
            _ => {
                self.recorder.bump("produce.failed");
                self.failed(i);
            }
        }
    }

    /// Sends batch `i` again after a pause, if it still has tag `tag`.
    fn retry(&mut self, i: usize, tag: u64) {
        let batch = &mut self.batches[i];
        if batch.done || batch.tag != tag {
            return;
        }
        let doubled = BACKOFF_MS << batch.sends.min(4);
        (batch.ready_ms, batch.flying) = (now_ms() + doubled.min(MOST_BACKOFF_MS), false);
        self.pending.insert(i);
    }

    /// Drops the connection: every request waiting on it ends with `why`, and its batches are
    /// sent again.
    fn lost(&mut self, why: &str) {
        let Some(conn) = &mut self.conn else {
            return;
        };
        let broker = conn.broker;
        let waiting: Vec<Waiting> = conn.waiting.drain(..).collect();
        for call in waiting {
            match call.call {
                Call::Produce { batch, tag, event } => {
                    self.end(event, Answer::None(why.to_owned()));
                    self.retry(batch, tag);
                }
                Call::Metadata => self.metadata = Wanted::Now,
                Call::InitProducerId { event } => {
                    self.asking_id = false;
                    self.end(event, Answer::None(why.to_owned()));
                }
            }
        }
        self.conn = None;
        self.maybe_elsewhere(broker, false);
        self.recorder.bump("produce.connections_lost");
    }

    fn learn(&mut self, answer: &MetadataResponse) {
        let brokers = answer.brokers.iter().flatten().map(|b| NodeId(b.node_id));
        self.known.brokers = brokers.collect();
        let topics = answer
            .topics
            .iter()
            .flatten()
            .filter(|t| t.error_code == NONE);
        self.known.partitions = topics
            .clone()
            .filter_map(|t| {
                let count = t.partitions.as_ref().map_or(0, Vec::len);
                Some((
                    t.name.clone()?,
                    i32::try_from(count).ok().filter(|n| *n > 0)?,
                ))
            })
            .collect();
        let leader = topics
            .flat_map(|t| t.partitions.iter().flatten())
            .map(|p| NodeId(p.leader_id))
            .find(|n| n.0 >= 0);
        self.known.leader = leader.or(self.known.leader);
    }

    /// Closes a gate of every broker for [`FILLED`], over a connection to each that nothing is
    /// read from meanwhile.
    async fn fill(&self, gate: Stall) {
        let bytes = match gate {
            Stall::FillFetchGate => self.fetch_the_last_stored().repeat(UNREAD_FETCHES),
            _ => i32::try_from(REQUEST_MEMORY)
                .unwrap_or(0)
                .to_be_bytes()
                .to_vec(),
        };
        let fills = self.plan.bootstrap.iter().map(async |broker| {
            let connect = TcpStream::connect((broker_host(*broker), KAFKA_PORT));
            if let Ok(Ok(mut stream)) = timeout(CONNECT_TIMEOUT, connect).await {
                let _ = stream.write_all(&bytes).await;
                sleep(FILLED).await;
                // A broker does not notice at once that a connection it writes to is gone, so the
                // answers are read in the end.
                let mut answers = vec![0; 64 * 1024];
                let silence = Duration::from_millis(BACKOFF_MS);
                while let Ok(Ok(1..)) = timeout(silence, stream.read(&mut answers)).await {}
            }
        });
        join_all(fills).await;
    }

    /// The bytes of a fetch of the batch it stored last; none when it has stored none.
    fn fetch_the_last_stored(&self) -> Vec<u8> {
        let Some((topic, partition, offset)) = self.stored.clone() else {
            return Vec::new();
        };
        let api_version = 12;
        let asked = Fetch {
            version: api_version,
            topic,
            topic_id: None,
            partition,
            offset,
            max_wait_ms: 0,
            min_bytes: 1,
            max_bytes: UNREAD_BYTES,
            partition_max_bytes: UNREAD_BYTES,
        };
        let header = Header::Request {
            api_key: FetchRequest::KEY,
            api_version,
            correlation_id: -1,
            client_id: Some(self.name.clone()),
        };
        let frame = Frame::request(header, fetch_request(&asked).into());
        frame.map(|frame| frame.to_vec()).unwrap_or_default()
    }

    /// Misbehaves for 12 s: sends the first half of a request and nothing more, then drops the
    /// connection; or reads no answer.
    async fn stall(&mut self, stall: Stall) {
        self.recorder.bump(match stall {
            Stall::MidRequest => "produce.stalled_mid_request",
            Stall::Unread => "produce.stalled_reading",
            Stall::FillProduceGate => "produce.filled_the_produce_gate",
            Stall::FillFetchGate => "produce.filled_the_fetch_gate",
        });
        if matches!(stall, Stall::FillProduceGate | Stall::FillFetchGate) {
            self.fill(stall).await;
            return;
        }
        if stall == Stall::MidRequest
            && let Some(conn) = &mut self.conn
        {
            let header = Header::Request {
                api_key: MetadataRequest::KEY,
                api_version: METADATA_VERSION,
                correlation_id: -1,
                client_id: Some(self.name.clone()),
            };
            if let Ok(frame) = Frame::request(header, MetadataRequest::default().into()) {
                let _ = conn.write.write_all(&frame[..frame.len() / 2]).await;
            }
            sleep(STALL).await;
            self.lost("connection: the producer stalled");
            return;
        }
        sleep(STALL).await;
    }
}

impl Wanted {
    /// Wanted now, unless it was asked for already.
    fn max_wanted(self) -> Self {
        match self {
            Self::No => Self::Now,
            other => other,
        }
    }
}

/// The answer of a request of kind `Q` in `frame`.
fn decode<Q: Request>(frame: &[u8], version: i16) -> Result<Q::Response, String> {
    let answer = Frame::response_from_bytes(frame, <Q::Response as ApiKey>::KEY, version)
        .map_err(|e| format!("decode: {e}"))?;
    Q::Response::try_from(answer.body).map_err(|_| "another kind of answer".to_owned())
}

/// The records of a batch: `count` records whose values start with `tag`, then the record's
/// number, padded to `value_bytes`; numbered from `sequenced` for an idempotent producer.
fn batch_of(
    tag: u64,
    count: u32,
    value_bytes: u32,
    sequenced: Option<Sequenced>,
) -> deflated::Frame {
    let now = i64::try_from(EPOCH_MS + now_ms()).unwrap_or(i64::MAX);
    let last = i32::try_from(count).unwrap_or(1) - 1;
    let mut builder = inflated::Batch::builder()
        .base_timestamp(now)
        .max_timestamp(now)
        .last_offset_delta(last);
    builder = match sequenced {
        Some(s) => builder
            .producer_id(s.producer.0)
            .producer_epoch(s.epoch)
            .base_sequence(s.first_seq),
        None => builder.producer_id(-1).producer_epoch(-1).base_sequence(-1),
    };
    for offset in 0..=last {
        let mut value = tag.to_be_bytes().to_vec();
        value.extend(offset.to_be_bytes());
        value.resize(
            value.len().max(usize::try_from(value_bytes).unwrap_or(0)),
            0,
        );
        let record = Record::builder()
            .offset_delta(offset)
            .value(Some(Bytes::from(value)));
        builder = builder.record(record);
    }
    let batch = builder
        .build()
        .and_then(deflated::Batch::try_from)
        .map(|batch| vec![batch])
        .unwrap_or_default();
    deflated::Frame { batches: batch }
}
