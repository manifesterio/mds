//! Gathers the batches of every connection into files, puts the files to S3 side by side, and
//! commits them one at a time in the order they were filled. Just before its commit, the batches
//! of idempotent producers in a file are checked against the producers' states, which live in the
//! memory of the run that owns them. A batch is answered only once its file is committed.
use crate::gate::Held;
use crate::segments::Segments;
use crate::topics::ProduceTopics;
use bytes::Bytes;
use mds_kafka_broker_core::batch::{CheckedBatch, Sequenced};
use mds_kafka_broker_core::ids::{FileName, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_core::producer::Verdict;
use mds_kafka_broker_storage::commits::{CommitError, Commits, FileCommit};
use mds_kafka_broker_storage::files::{FileBody, FileError, Files, Slice};
use mds_kafka_broker_storage::garbage::Garbage;
use mds_kafka_broker_storage::owners::Owners;
use mds_kafka_broker_storage::registry::{Registry, ReserveError};
use mds_kafka_protocol::ErrorCode;
use metrics::{counter, gauge, histogram};
use producers::{Place, Producers};
use pulicat_proto::v1::Version;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, sleep_until};

mod producers;

/// A file is closed this long after its first batch.
const FLUSH_AFTER: Duration = Duration::from_millis(250);

/// A file is closed before the batch that would take it past this size.
const FLUSH_BYTES: usize = 8 * 1024 * 1024;

/// The most topics in a file. A commit takes 4 ops besides one per topic, of the 100 a Submit
/// holds.
const MAX_TOPICS: usize = 96;

/// The most batches in a file. Each batch adds at most a slice to the file record, a counter and
/// a claim to the commit, so the record stays below pulicat's 64 KiB value and the commit below
/// its 350 KiB log entry, with a fifth to spare.
const MAX_BATCHES: usize = 2_000;

/// The most files put or being committed at once.
const UNDER_WAY: usize = 4;

/// How many file numbers a run reserves at once.
const RESERVED_AT_ONCE: u64 = 64;

/// The pause before a call pulicat did not answer is tried again.
const RETRY_PAUSE: Duration = Duration::from_millis(200);

/// The base offset of a stored batch, or the code its partition is answered with.
pub type Stored = Result<i64, ErrorCode>;

/// What a writer works with.
#[derive(Debug)]
pub struct Tools {
    pub run: RunId,
    pub files: Files,
    /// Where each file put is kept for the reads that follow.
    pub segments: Segments,
    pub commits: Commits,
    pub owners: Owners,
    pub registry: Registry,
    /// Where the files are queued that the run put, or may have put, and will not commit.
    pub garbage: Garbage,
    /// How long the objects of those are kept.
    pub orphan_sweep_delay: Duration,
    /// Told of every topic a commit finds deleted.
    pub topics: Arc<ProduceTopics>,
}

/// A batch on its way into a file.
#[derive(Debug)]
struct Queued {
    at: TopicPartition,
    batch: CheckedBatch,
    answer: oneshot::Sender<Stored>,
    held: Held,
}

/// Which files of a run may be collected. A run commits its files in the order of their numbers, so
/// one number says it for all.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Settled {
    /// The highest file number whose commit is over: the run will not send a commit of it, or of
    /// any before it, again. Until then a file must not be collected, even when its record was
    /// trimmed: its `w/` record is what stops a commit sent again from applying.
    pub through: u64,
    /// The first file that may be in S3 with nothing that points at it: its commit ended with no
    /// definite answer. Only the sweep finds it, once the run is fenced, and the sweep looks above
    /// `collected` of the run record. So `collected` stays below this one.
    pub in_doubt: Option<u64>,
}

/// The way in for produce handlers. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Writer {
    queue: mpsc::UnboundedSender<Queued>,
    settled: watch::Receiver<Settled>,
}

impl Writer {
    /// A writer for the run of `tools`, and the work behind it, which ends only when the run is
    /// found fenced.
    pub fn new(tools: Tools) -> (Self, impl Future<Output = ()> + Send + 'static) {
        let (queue, batches) = mpsc::unbounded_channel();
        let (over, settled) = watch::channel(Settled::default());
        (Self { queue, settled }, write(tools, batches, over))
    }

    /// Queues a batch for partition `at`, with the room `held` of its request in the read gate,
    /// which the writer keeps until the batch is stored or refused. Batches queued one after
    /// another are stored in that order. The answer is dropped, unsent, when the run ends first.
    pub fn append(
        &self,
        at: TopicPartition,
        batch: CheckedBatch,
        held: Held,
    ) -> oneshot::Receiver<Stored> {
        let (answer, stored) = oneshot::channel();
        let _ = self.queue.send(Queued {
            at,
            batch,
            answer,
            held,
        });
        stored
    }

    /// The files of the run that may be collected by now.
    pub fn settled(&self) -> Settled {
        *self.settled.borrow()
    }
}

/// A file being filled.
#[derive(Default)]
struct Filling {
    batches: Vec<(TopicPartition, CheckedBatch)>,
    answers: Vec<oneshot::Sender<Stored>>,
    rooms: Vec<Held>,
    bytes: usize,
    topics: BTreeSet<TopicNum>,
    /// Each partition's records in the file. A slice counts them in 32 bits, and a batch may
    /// claim up to 2^31 - 1, so a file is closed before they would pass `u32::MAX`.
    records: BTreeMap<TopicPartition, u64>,
}

/// A closed file: where its batches are, their producers, how to answer them, and its put.
struct Closed {
    name: FileName,
    bytes: u64,
    places: Vec<Slice>,
    sequenced: Vec<Option<Sequenced>>,
    footer_batches: Vec<Option<u32>>,
    answers: Vec<Option<oneshot::Sender<Stored>>>,
    put: JoinHandle<Result<(), FileError>>,
    /// When its first batch joined it.
    started: Instant,
    /// The room of its batches' requests, given back when the file is dropped: once it is
    /// settled or given up, or the writer ends.
    _rooms: Vec<Held>,
}

impl Filling {
    /// Whether `queued` may join the file: an empty file takes any batch.
    fn fits(&self, queued: &Queued) -> bool {
        let at = queued.at;
        let topics = self.topics.len() + usize::from(!self.topics.contains(&at.topic));
        let records = self.records.get(&at).copied().unwrap_or(0);
        self.batches.is_empty()
            || (self.bytes + queued.batch.bytes.len() <= FLUSH_BYTES
                && topics <= MAX_TOPICS
                && self.batches.len() < MAX_BATCHES
                && u32::try_from(records + u64::from(queued.batch.records)).is_ok())
    }

    fn push(&mut self, queued: Queued) {
        self.bytes += queued.batch.bytes.len();
        self.topics.insert(queued.at.topic);
        *self.records.entry(queued.at).or_default() += u64::from(queued.batch.records);
        self.batches.push((queued.at, queued.batch));
        self.answers.push(queued.answer);
        self.rooms.push(queued.held);
    }

    /// Lays the file out and starts its put.
    fn close(self, name: FileName, tools: &Tools, started: Instant) -> Closed {
        let body = FileBody::of(&self.batches);
        let (files, segments) = (tools.files.clone(), tools.segments.clone());
        let bytes = u64::try_from(body.payload.content_length()).unwrap_or(u64::MAX);
        let (places, footer_batches) = (body.places.clone(), body.footer_batches.clone());
        Closed {
            name,
            bytes,
            places,
            sequenced: self.batches.iter().map(|(_, b)| b.sequenced).collect(),
            footer_batches,
            answers: self.answers.into_iter().map(Some).collect(),
            put: tokio::spawn(async move {
                let putting = gauge!("kafka_files_putting");
                putting.increment(1);
                let put = files.put(name, &body).await;
                putting.decrement(1);
                if put.is_ok() {
                    // The file's batches lie apart: one copy joins them.
                    segments.keep(name, Bytes::from(body.payload));
                }
                put
            }),
            started,
            _rooms: self.rooms,
        }
    }
}

/// The filler and the committer, with at most `UNDER_WAY` files between them, the one being
/// committed included. Ends when either ends.
async fn write(
    tools: Tools,
    batches: mpsc::UnboundedReceiver<Queued>,
    settled: watch::Sender<Settled>,
) {
    let (closed, files) = mpsc::channel(UNDER_WAY - 1);
    tokio::select! {
        () = fill(&tools, batches, closed) => {}
        () = commit_in_order(&tools, files, settled) => {}
    }
}

/// Fills a file from the queue until 250 ms after its first batch, until it is full, or until a
/// batch does not fit, which then starts the next file. Gives each file the next reserved number
/// and starts its put once there is room among the files under way. Ends when the run is fenced.
async fn fill(
    tools: &Tools,
    mut batches: mpsc::UnboundedReceiver<Queued>,
    closed: mpsc::Sender<Closed>,
) {
    let (mut numbers, mut next): (Range<u64>, Option<Queued>) = (0..0, None);
    loop {
        let first = match next.take() {
            Some(queued) => queued,
            None => match batches.recv().await {
                Some(queued) => queued,
                None => return,
            },
        };
        let mut file = Filling::default();
        file.push(first);
        let started = Instant::now();
        let deadline = started + FLUSH_AFTER;
        while file.bytes < FLUSH_BYTES {
            let queued = tokio::select! {
                () = sleep_until(deadline) => break,
                queued = batches.recv() => queued,
            };
            let Some(queued) = queued else { break };
            if !file.fits(&queued) {
                next = Some(queued);
                break;
            }
            file.push(queued);
        }
        if numbers.is_empty() {
            let Some(reserved) = reserve(tools).await else {
                for answer in file.answers {
                    let _ = answer.send(Err(ErrorCode::NotLeaderOrFollower));
                }
                return;
            };
            numbers = reserved;
        }
        let name = FileName {
            run: tools.run,
            seq: numbers.start,
        };
        numbers.start += 1;
        let Ok(room) = closed.reserve().await else {
            return;
        };
        room.send(file.close(name, tools, started));
    }
}

/// The next file numbers of the run, or `None` when it is fenced. Tries again while pulicat does
/// not take the reservation.
async fn reserve(tools: &Tools) -> Option<Range<u64>> {
    loop {
        match tools.registry.reserve(tools.run, RESERVED_AT_ONCE).await {
            Ok(numbers) => return Some(numbers),
            Err(ReserveError::Fenced) => {
                tracing::warn!(run = tools.run.0, "the run is fenced; it stops writing");
                return None;
            }
            Err(ReserveError::Store(error)) => {
                tracing::warn!(%error, "could not reserve file numbers; trying again");
                sleep(RETRY_PAUSE).await;
            }
        }
    }
}

/// How the commit of a file ended.
enum Ended {
    Committed,
    /// It never will be: S3 did not take the file, or none of its batches is to be stored.
    NotCommitted,
    /// It is not known which of the two.
    InDoubt,
    /// The run is fenced, and commits nothing more.
    Fenced,
}

/// Takes the closed files in the order they were filled, waits for each one's put, commits it
/// and answers its batches. A file that is not to be committed is queued to be deleted before the
/// next one is committed. Ends when the run is fenced.
async fn commit_in_order(
    tools: &Tools,
    mut files: mpsc::Receiver<Closed>,
    settled: watch::Sender<Settled>,
) {
    let mut producers = Producers::default();
    let delay = tools.orphan_sweep_delay;
    while let Some(mut file) = files.recv().await {
        let name = file.name;
        let put = (&mut file.put).await;
        let failure = match put {
            Ok(Ok(())) => None,
            Ok(Err(error)) => Some(format!("{error:?}")),
            Err(error) => Some(error.to_string()),
        };
        let ended = if let Some(failure) = failure {
            tracing::warn!(%failure, file = name.seq, "S3 did not take a file");
            answer_all(&mut file.answers, Err(ErrorCode::KafkaStorageError));
            // Its requests have their answers: their room does not wait for the queue.
            drop(file);
            Ended::NotCommitted
        } else {
            settle(tools, &mut producers, file).await
        };
        let in_doubt = match ended {
            Ended::Committed => false,
            Ended::NotCommitted => match tools.garbage.discard(name, delay).await {
                Ok(true) => false,
                Ok(false) => return,
                Err(error) => {
                    tracing::warn!(%error, file = name.seq, "could not queue a dead file");
                    true
                }
            },
            Ended::InDoubt => true,
            Ended::Fenced => return,
        };
        settled.send_modify(|settled| {
            settled.through = name.seq;
            if in_doubt {
                settled.in_doubt.get_or_insert(name.seq);
            }
        });
    }
}

/// Commits `file` and answers its batches. First this run makes sure it owns every producer in
/// the file and knows its state; then each batch of a producer gets its verdict, in the order
/// the batches came, and only those to store are committed. A refusal is answered only once the
/// run is known to still own the producer: the commit's check of `pt/{run}` shows it, or a read
/// of it when nothing is stored. When another run took a producer, or a topic is found deleted,
/// the owners are read again and the rest of the file is committed again.
async fn settle(tools: &Tools, producers: &mut Producers, mut file: Closed) -> Ended {
    let mut fixed: Vec<Option<ErrorCode>> = vec![None; file.places.len()];
    loop {
        producers
            .own(&tools.owners, tools.run, &file, &mut fixed)
            .await;
        let verdicts = producers.verdicts(&file, &fixed);
        let kept: Vec<usize> = (0..verdicts.len())
            .filter(|&i| verdicts[i] == Verdict::Store)
            .collect();
        let slices = slices(&file.places, &kept);
        if kept.is_empty() {
            if !refusals_hold(tools, producers, &verdicts, &fixed).await {
                continue;
            }
            answer_each(&mut file, &verdicts, &[]);
            return Ended::NotCommitted;
        }
        let mut refused: Vec<u32> = (0..verdicts.len())
            .filter(|&i| verdicts[i] != Verdict::Store)
            .filter_map(|i| file.footer_batches[i])
            .collect();
        refused.sort_unstable();
        let commit = FileCommit {
            file: file.name,
            bytes: file.bytes,
            taken: producers.taken,
            claims: producers.claims(&file, &kept),
            slices,
            refused,
        };
        let error = match tools.commits.commit(&commit).await {
            Ok(done) => {
                count_stored(&file, &kept);
                let bases = bases(&file.places, &kept, &done.ends);
                producers.stored(&file, &kept, &bases);
                answer_each(&mut file, &verdicts, &bases);
                return Ended::Committed;
            }
            Err(CommitError::Taken) => {
                producers.taken_from(taken(tools).await);
                continue;
            }
            Err(CommitError::Claimed) => continue,
            Err(CommitError::TopicGone(num)) => {
                tools.topics.forget(num);
                let code = ErrorCode::UnknownTopicOrPartition;
                fix(&mut fixed, &file, |at, _| at.topic == num, code);
                continue;
            }
            Err(CommitError::AlreadyCommitted) => {
                producers.forget(&file);
                answer_each(&mut file, &verdicts, &[]);
                return Ended::Committed;
            }
            Err(error) => error,
        };
        let (code, ended) = match error {
            CommitError::Fenced => (ErrorCode::NotLeaderOrFollower, Ended::Fenced),
            _ => (ErrorCode::UnknownServerError, Ended::InDoubt),
        };
        // Whether the commit applied is not certain: the next use of its producers rebuilds them
        // from the files.
        producers.forget(&file);
        tracing::warn!(?error, file = file.name.seq, "a file was not committed");
        answer_all(&mut file.answers, Err(code));
        return ended;
    }
}

/// Counts the file committed and its batches `kept`.
fn count_stored(file: &Closed, kept: &[usize]) {
    let bytes: u64 = kept.iter().map(|&i| file.places[i].len).sum();
    counter!("kafka_files_committed_total").increment(1);
    counter!("kafka_batches_stored_total").increment(u64::try_from(kept.len()).unwrap_or(0));
    counter!("kafka_bytes_stored_total").increment(bytes);
    histogram!("kafka_file_commit_seconds").record(file.started.elapsed());
}

/// Whether the refusals among `verdicts`, when nothing is stored, may be answered: this run
/// still owns their producers, since `pt/{run}` is still at the version known. When it is not,
/// the owners are to be read again.
async fn refusals_hold(
    tools: &Tools,
    producers: &mut Producers,
    verdicts: &[Verdict<Place>],
    fixed: &[Option<ErrorCode>],
) -> bool {
    let refusing = |(i, verdict): (usize, &Verdict<Place>)| {
        fixed[i].is_none() && matches!(verdict, Verdict::Refuse(_))
    };
    if !verdicts.iter().enumerate().any(refusing) {
        return true;
    }
    let taken = taken(tools).await;
    if taken == producers.taken {
        return true;
    }
    producers.taken_from(taken);
    false
}

/// The version of `pt/{run}`, read again after a pause until pulicat answers: nothing waits on it
/// but the file being committed, and the end of the run ends the wait.
async fn taken(tools: &Tools) -> Option<Version> {
    loop {
        match tools.owners.taken(tools.run).await {
            Ok(taken) => return taken,
            Err(error) => {
                tracing::warn!(%error, "could not read whether a producer was taken; trying again");
                sleep(RETRY_PAUSE).await;
            }
        }
    }
}

/// Answers with `code` each batch of `file` not answered yet whose partition and producer
/// `which` picks.
fn fix(
    fixed: &mut [Option<ErrorCode>],
    file: &Closed,
    which: impl Fn(TopicPartition, Option<Sequenced>) -> bool,
    code: ErrorCode,
) {
    for (i, (place, sequenced)) in file.places.iter().zip(&file.sequenced).enumerate() {
        if which(place.at, *sequenced) {
            fixed[i].get_or_insert(code);
        }
    }
}

/// The base offset of each batch `kept`, from each partition's high watermark just after the
/// commit; `None` for the others.
fn bases(
    places: &[Slice],
    kept: &[usize],
    ends: &BTreeMap<TopicPartition, u64>,
) -> Vec<Option<i64>> {
    let mut next: BTreeMap<TopicPartition, u64> = BTreeMap::new();
    for &i in kept {
        *next.entry(places[i].at).or_default() += u64::from(places[i].records);
    }
    for (at, records) in &mut next {
        *records = ends.get(at).map_or(0, |end| end.saturating_sub(*records));
    }
    let mut bases = vec![None; places.len()];
    for &i in kept {
        let Slice { at, records, .. } = places[i];
        let base = next.get_mut(&at).map_or(0, |base| {
            let first = *base;
            *base += u64::from(records);
            first
        });
        bases[i] = Some(i64::try_from(base).unwrap_or(i64::MAX));
    }
    bases
}

/// Answers each batch of `file` by its verdict. `bases` holds the base offset of each batch
/// stored; a batch stored without one, when the offsets of the commit are not known, is answered
/// REQUEST_TIMED_OUT.
fn answer_each(file: &mut Closed, verdicts: &[Verdict<Place>], bases: &[Option<i64>]) {
    let stored = |i: usize| {
        bases
            .get(i)
            .copied()
            .flatten()
            .ok_or(ErrorCode::RequestTimedOut)
    };
    for (i, verdict) in verdicts.iter().enumerate() {
        let stored = match *verdict {
            Verdict::Store => stored(i),
            Verdict::Duplicate(Some(Place::InFile(original))) => stored(original),
            Verdict::Duplicate(Some(Place::Offset(base))) => Ok(base),
            Verdict::Duplicate(None) => Err(ErrorCode::DuplicateSequenceNumber),
            Verdict::Refuse(code) => Err(code),
        };
        answer(&mut file.answers[i], stored);
    }
}

/// The places of the batches `kept`, in file order, neighbours of one partition joined.
fn slices(places: &[Slice], kept: &[usize]) -> Vec<Slice> {
    let mut sorted: Vec<Slice> = kept.iter().map(|&i| places[i]).collect();
    sorted.sort_by_key(|slice| slice.start);
    let mut joined: Vec<Slice> = Vec::with_capacity(sorted.len());
    for slice in sorted {
        match joined.last_mut() {
            Some(last) if last.at == slice.at && last.start + last.len == slice.start => {
                last.len += slice.len;
                last.records += slice.records;
            }
            _ => joined.push(slice),
        }
    }
    joined
}

fn answer(answer: &mut Option<oneshot::Sender<Stored>>, stored: Stored) {
    if let Some(answer) = answer.take() {
        let _ = answer.send(stored);
    }
}

fn answer_all(answers: &mut [Option<oneshot::Sender<Stored>>], stored: Stored) {
    for each in answers {
        answer(each, stored);
    }
}
