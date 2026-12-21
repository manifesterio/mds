//! The verdict on a batch of an idempotent producer, against what is known of the producer on
//! its partition, as Kafka 3.9.1 gives it.
use mds_kafka_broker_core::batch::Sequenced;
use mds_kafka_broker_core::ids::ProducerId;
use mds_kafka_broker_core::producer::{ProducerState, Verdict};
use mds_kafka_protocol::ErrorCode;

/// A batch: its epoch, first and last sequence.
type Batch = (i16, i32, i32);

/// Batches stored, each at its place if known.
type Stored = &'static [(Batch, Option<u32>)];

fn sequenced((epoch, first_seq, last_seq): Batch) -> Sequenced {
    Sequenced {
        producer: ProducerId(7),
        epoch,
        first_seq,
        last_seq,
    }
}

/// The state after these batches were stored in order, each at its place if known.
fn state(stored: Stored) -> ProducerState<u32> {
    let mut state = ProducerState::default();
    for &(batch, place) in stored {
        state.record(&sequenced(batch), place);
    }
    state
}

/// Six batches of epoch 2, sequences 0 to 11, two each, at places 0 to 5.
const SIX: Stored = &[
    ((2, 0, 1), Some(0)),
    ((2, 2, 3), Some(1)),
    ((2, 4, 5), Some(2)),
    ((2, 6, 7), Some(3)),
    ((2, 8, 9), Some(4)),
    ((2, 10, 11), Some(5)),
];

const OUT_OF_ORDER: Verdict<u32> = Verdict::Refuse(ErrorCode::OutOfOrderSequenceNumber);

const WRAPPED: Stored = &[((0, i32::MAX - 1, i32::MAX), Some(9))];

const REBUILT: Stored = &[((2, 0, 1), None), ((2, 2, 3), None)];

const BUMPED: Stored = &[((2, 0, 1), Some(0)), ((3, 0, 0), Some(1))];

/// Each row: what it shows, the batches stored, the batch, and its verdict.
const ROWS: &[(&str, Stored, Batch, Verdict<u32>)] = &[
    (
        "nothing known: any sequence",
        &[],
        (0, 7, 9),
        Verdict::Store,
    ),
    ("nothing known: any epoch", &[], (5, 0, 0), Verdict::Store),
    (
        "an older epoch",
        SIX,
        (1, 12, 12),
        Verdict::Refuse(ErrorCode::InvalidProducerEpoch),
    ),
    (
        "an older epoch with the sequences of a stored batch",
        SIX,
        (1, 10, 11),
        Verdict::Refuse(ErrorCode::InvalidProducerEpoch),
    ),
    (
        "a newer epoch from sequence 0",
        SIX,
        (3, 0, 4),
        Verdict::Store,
    ),
    (
        "a newer epoch from sequence 12",
        SIX,
        (3, 12, 12),
        OUT_OF_ORDER,
    ),
    (
        "the last batch again",
        SIX,
        (2, 10, 11),
        Verdict::Duplicate(Some(5)),
    ),
    (
        "the oldest of the last 5 again",
        SIX,
        (2, 2, 3),
        Verdict::Duplicate(Some(1)),
    ),
    (
        "a batch older than the last 5 again",
        SIX,
        (2, 0, 1),
        OUT_OF_ORDER,
    ),
    (
        "the same first sequence, another last",
        SIX,
        (2, 10, 12),
        OUT_OF_ORDER,
    ),
    ("the next sequence", SIX, (2, 12, 20), Verdict::Store),
    ("a gap", SIX, (2, 13, 13), OUT_OF_ORDER),
    ("a sequence already passed", SIX, (2, 11, 11), OUT_OF_ORDER),
    ("0 follows i32::MAX", WRAPPED, (0, 0, 3), Verdict::Store),
    (
        "1 does not follow i32::MAX",
        WRAPPED,
        (0, 1, 3),
        OUT_OF_ORDER,
    ),
    (
        "a rebuilt batch again",
        REBUILT,
        (2, 2, 3),
        Verdict::Duplicate(None),
    ),
    ("after a rebuilt batch", REBUILT, (2, 4, 4), Verdict::Store),
    (
        "a new epoch starts again: a batch of the old one",
        BUMPED,
        (2, 0, 1),
        Verdict::Refuse(ErrorCode::InvalidProducerEpoch),
    ),
    (
        "a new epoch starts again: its batch",
        BUMPED,
        (3, 0, 0),
        Verdict::Duplicate(Some(1)),
    ),
    (
        "a new epoch starts again: the next",
        BUMPED,
        (3, 1, 1),
        Verdict::Store,
    ),
];

#[test]
fn the_verdict_on_a_batch() {
    let mut wrong = Vec::new();
    for &(row, stored, batch, expected) in ROWS {
        let verdict = state(stored).verdict(&sequenced(batch));
        if verdict != expected {
            wrong.push(format!("{row}: expected {expected:?}, got {verdict:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_second_copy_of_a_batch_just_noted_is_a_duplicate_of_the_first() {
    let mut state = state(SIX);
    let batch = sequenced((2, 12, 12));
    assert_eq!(state.verdict(&batch), Verdict::Store);
    state.record(&batch, Some(6));
    assert_eq!(state.verdict(&batch), Verdict::Duplicate(Some(6)));
    assert_eq!(state.verdict(&sequenced((2, 13, 13))), Verdict::Store);
}
