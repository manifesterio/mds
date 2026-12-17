//! One checker per invariant. Each reads a [`History`] and returns the violations it finds.
//!
//! The checkers read three things: the commits of the `cluster` table in their real order, what
//! the clients were answered, and what the runs did. A call with no answer, or one answered
//! `REQUEST_TIMED_OUT`, may or may not have been applied, so nothing is concluded from it. When a
//! read happened is known only to lie between the start and the end of its call; which entries
//! of the log it may have seen follows from when each entry was sent and first seen (see
//! [`Timeline::window`]).
mod catalog;
mod producer_ids;
mod registry;
mod routing;

pub use catalog::{
    catalog_consistent, deleted_topics_stay_deleted, no_unknown_server_errors, one_create_wins,
    partitions_only_grow, topic_numbers_never_reused,
};
pub use producer_ids::producer_ids_are_unique;
pub use registry::one_unfenced_run_per_node;
pub use routing::{
    dead_brokers_are_left_out, dead_checked_calls, metadata_answers_the_clients_zone, settled_calls,
};

use crate::history::{Answer, Event, History};
use mds_kafka_protocol::ErrorCode;
use std::fmt::Write as _;

/// A checker: every violation it finds in a history.
pub type Checker = fn(&History) -> Vec<crate::history::Violation>;

/// Every checker, by name.
pub const ALL: [(&str, Checker); 10] = [
    ("catalog_consistent", catalog_consistent),
    ("topic_numbers_never_reused", topic_numbers_never_reused),
    ("one_create_wins", one_create_wins),
    ("partitions_only_grow", partitions_only_grow),
    ("deleted_topics_stay_deleted", deleted_topics_stay_deleted),
    ("one_unfenced_run_per_node", one_unfenced_run_per_node),
    (
        "metadata_answers_the_clients_zone",
        metadata_answers_the_clients_zone,
    ),
    ("dead_brokers_are_left_out", dead_brokers_are_left_out),
    ("no_unknown_server_errors", no_unknown_server_errors),
    ("producer_ids_are_unique", producer_ids_are_unique),
];

/// Every violation every checker finds.
pub fn check_all(history: &History) -> Vec<crate::history::Violation> {
    ALL.iter().flat_map(|(_, check)| check(history)).collect()
}

fn code(error: ErrorCode) -> i16 {
    error.into()
}

/// The error code and topic id of a topic call's answer.
fn topic_answer(event: &Event) -> Option<(i16, [u8; 16])> {
    match event.answer {
        Answer::Topic {
            error_code,
            topic_id,
        } => Some((error_code, topic_id)),
        _ => None,
    }
}

/// A short name for a topic id in a message.
fn short(id: &[u8; 16]) -> String {
    id.iter().take(4).fold(String::new(), |mut text, b| {
        let _ = write!(text, "{b:02x}");
        text
    })
}
