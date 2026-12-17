//! Producer ids.
use crate::history::{Answer, Event, History, Violation};
use std::collections::BTreeMap;

const UNIQUE: &str = "producer_ids_are_unique";

/// No producer id is given out twice: each broker hands out the ids of its blocks once, and no
/// two blocks overlap, whichever brokers took them and however often they restarted.
///
/// Read in every `InitProducerId` answer without an error.
pub fn producer_ids_are_unique(history: &History) -> Vec<Violation> {
    let mut first: BTreeMap<i64, &Event> = BTreeMap::new();
    let mut found = Vec::new();
    for event in &history.events {
        let Answer::ProducerId {
            error_code: 0,
            producer_id,
        } = event.answer
        else {
            continue;
        };
        let Some(earlier) = first.insert(producer_id, event) else {
            continue;
        };
        found.push(Violation::new(
            UNIQUE,
            format!(
                "producer id {producer_id} was given to client {} by node {} at {} ms and to \
                 client {} by node {} at {} ms",
                earlier.client,
                earlier.broker.0,
                earlier.start_ms,
                event.client,
                event.broker.0,
                event.start_ms
            ),
        ));
    }
    found
}
