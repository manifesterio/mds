//! What brokers do under load: the bytes of requests they hold, and the answers once faults end.
use crate::history::{Answer, History, Op, Violation};

const MEMORY: &str = "held_bytes_stay_within_the_limit";
const ANSWERED: &str = "produces_are_answered_after_the_heal";

const REQUEST_TIMED_OUT: i16 = 7;
const KAFKA_STORAGE_ERROR: i16 = 56;

/// How long after the heal brokers may still be settling: produces sent later must be answered
/// in time.
pub const SETTLE_MS: u64 = 20_000;

/// No broker process holds more bytes of requests than it is told it may, counted in whole KiB.
pub fn held_bytes_stay_within_the_limit(history: &History) -> Vec<Violation> {
    let limit = history.request_memory.div_ceil(1024) * 1024;
    let over = history
        .held_bytes
        .iter()
        .filter(|(_, _, bytes)| *bytes > limit);
    over.map(|(node, at, bytes)| {
        Violation::new(
            MEMORY,
            format!(
                "node {} held {bytes} bytes of requests at {at} ms, past {limit}",
                node.0
            ),
        )
    })
    .collect()
}

/// Once the heal has settled, every produce that waits for an answer gets one within its timeout,
/// and it is neither `REQUEST_TIMED_OUT` nor `KAFKA_STORAGE_ERROR`. Only a call that could not
/// connect goes unanswered. A fault of the background jobs that ends the run of a broker comes after
/// the heal: the calls to that broker which it met, or which came before it settled again, are not
/// judged.
pub fn produces_are_answered_after_the_heal(history: &History) -> Vec<Violation> {
    let Some(settled) = history.healed_ms.map(|at| at + SETTLE_MS) else {
        return Vec::new();
    };
    let mut found = Vec::new();
    for event in &history.events {
        let Op::Produce { acks, batch, .. } = &event.op else {
            continue;
        };
        let run_ended = history.job_faults.iter().any(|fault| {
            fault.ended_its_run
                && fault.node == event.broker
                && fault.from_ms <= event.end_ms
                && (fault.until_ms).is_none_or(|at| event.start_ms < at + SETTLE_MS)
        });
        if *acks == 0 || event.start_ms < settled || run_ended {
            continue;
        }
        let late = match &event.answer {
            Answer::Produced { error_code, .. } => {
                matches!(*error_code, REQUEST_TIMED_OUT | KAFKA_STORAGE_ERROR)
            }
            Answer::None(why) => !why.starts_with("connect:"),
            _ => false,
        };
        if late {
            found.push(Violation::new(
                ANSWERED,
                format!(
                    "client {} sent batch {:#x} to node {} at {} ms, after the heal settled at \
                     {settled} ms, and got {:?} at {} ms",
                    event.client,
                    batch.tag,
                    event.broker.0,
                    event.start_ms,
                    event.answer,
                    event.end_ms
                ),
            ));
        }
    }
    found
}
