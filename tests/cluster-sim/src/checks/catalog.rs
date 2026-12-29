//! The topic catalog: consistency, numbers, racing creates, partition counts and deletes.
use super::{code, short, topic_answer};
use crate::history::{Answer, Event, History, Op, TopicAnswer, TopicRecord, Violation, Write};
use crate::table::{Catalog, Timeline};
use mds_kafka_broker_core::ids::TopicNum;
use mds_kafka_protocol::ErrorCode;
use std::collections::{BTreeMap, BTreeSet};

const CONSISTENT: &str = "catalog_consistent";
const NUMBERS: &str = "topic_numbers_never_reused";
const ONE_CREATE: &str = "one_create_wins";
const GROW: &str = "partitions_only_grow";
const DELETED: &str = "deleted_topics_stay_deleted";
const SERVER_ERRORS: &str = "no_unknown_server_errors";

/// The catalog is consistent, and every read sees it as it stood at one moment of the read.
///
/// After every commit: for every topic record `t/{n}`, its name key and its id key point at `n`;
/// every name key and id key points at a record that has that name or id. Names and ids are
/// therefore unique.
///
/// Every Metadata answer for a topic, by name or by id, and every answer for all topics, is the
/// catalog as it stood after some entry of the log that the call may have seen: the topic with
/// that id and partition count, or no topic, when the answer says it is unknown.
pub fn catalog_consistent(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let mut catalog = Catalog::default();
    for (i, commit) in history.commits.iter().enumerate() {
        for write in &commit.writes {
            catalog.apply(write);
        }
        if let Some(problem) = inconsistency(&catalog) {
            found.push(Violation::new(
                CONSISTENT,
                format!("after commit {i} (position {}): {problem}", commit.pos),
            ));
            break;
        }
    }
    let timeline = Timeline::new(&history.commits);
    for event in &history.events {
        if let Some(problem) = unseen_read(&timeline, event) {
            found.push(Violation::new(CONSISTENT, problem));
        }
    }
    found
}

fn inconsistency(catalog: &Catalog) -> Option<String> {
    for (num, topic) in &catalog.topics {
        if catalog.names.get(&topic.name) != Some(num) {
            return Some(format!(
                "t/{} is named {} but tn/{} points at {:?}",
                num.0,
                topic.name,
                topic.name,
                catalog.names.get(&topic.name)
            ));
        }
        if catalog.ids.get(&topic.topic_id) != Some(num) {
            return Some(format!(
                "t/{} has id {} but its id key points at {:?}",
                num.0,
                short(&topic.topic_id),
                catalog.ids.get(&topic.topic_id)
            ));
        }
    }
    for (name, num) in &catalog.names {
        if catalog.topics.get(num).is_none_or(|t| t.name != *name) {
            return Some(format!(
                "tn/{name} points at t/{}, which is not {name}",
                num.0
            ));
        }
    }
    for (id, num) in &catalog.ids {
        if catalog.topics.get(num).is_none_or(|t| t.topic_id != *id) {
            return Some(format!(
                "ti/{} points at t/{}, which does not have that id",
                short(id),
                num.0
            ));
        }
    }
    None
}

/// Whether `answer` is what `catalog` says of the topic asked by name or id.
fn agrees(catalog: &Catalog, answer: &TopicAnswer, by_id: bool) -> bool {
    let topic = if by_id {
        catalog.by_id(&answer.topic_id)
    } else {
        catalog.by_name(&answer.name)
    };
    if answer.error_code == 0 {
        topic.is_some_and(|t| same(t, answer))
    } else {
        topic.is_none()
    }
}

fn same(topic: &TopicRecord, answer: &TopicAnswer) -> bool {
    topic.name == answer.name
        && topic.topic_id == answer.topic_id
        && usize::try_from(topic.partitions).ok() == Some(answer.partitions.len())
}

/// A Metadata answer that no state the call may have seen gives.
fn unseen_read(timeline: &Timeline, event: &Event) -> Option<String> {
    let Answer::Metadata { topics, .. } = &event.answer else {
        return None;
    };
    let unknown = [
        code(ErrorCode::UnknownTopicOrPartition),
        code(ErrorCode::UnknownTopicId),
    ];
    let checked = |t: &&TopicAnswer| t.error_code == 0 || unknown.contains(&t.error_code);
    let (start, end) = (event.start_ms, event.end_ms);
    match &event.op {
        Op::Metadata { topics: None, .. } => {
            if topics.iter().any(|t| t.error_code != 0) {
                return None;
            }
            let fits = |c: &Catalog| {
                c.topics.len() == topics.len()
                    && topics
                        .iter()
                        .all(|a| c.by_name(&a.name).is_some_and(|t| same(t, a)))
            };
            (!timeline.some_state(start, end, fits)).then(|| {
                format!(
                    "client {} at {start}..{end} ms listed {} topics that the catalog never held \
                     together then: {:?}",
                    event.client,
                    topics.len(),
                    topics.iter().map(|t| &t.name).collect::<Vec<_>>()
                )
            })
        }
        Op::Metadata { .. } | Op::MetadataById { .. } => {
            let by_id = matches!(event.op, Op::MetadataById { .. });
            topics.iter().filter(checked).find_map(|answer| {
                let fits = |c: &Catalog| agrees(c, answer, by_id);
                (!timeline.some_state(start, end, fits)).then(|| {
                    format!(
                        "client {} at {start}..{end} ms was answered {} ({}, error {}, {} \
                         partitions), which the catalog never said then",
                        event.client,
                        answer.name,
                        short(&answer.topic_id),
                        answer.error_code,
                        answer.partitions.len()
                    )
                })
            })
        }
        _ => None,
    }
}

/// A topic number belongs to one topic for ever, even after the topic is deleted.
///
/// The topic counter never goes down, every topic record carries a number the counter has
/// given out, the record and the deleted-topic record of a number always hold the same name and
/// id, and a number whose topic was deleted never has a topic record again.
pub fn topic_numbers_never_reused(history: &History) -> Vec<Violation> {
    let mut counter = 0;
    let mut owner: BTreeMap<TopicNum, ([u8; 16], String)> = BTreeMap::new();
    let mut deleted: BTreeSet<TopicNum> = BTreeSet::new();
    let fail =
        |i: usize, problem: String| vec![Violation::new(NUMBERS, format!("commit {i}: {problem}"))];
    for (i, commit) in history.commits.iter().enumerate() {
        for write in &commit.writes {
            match write {
                Write::Counter(n) if *n < counter => {
                    return fail(
                        i,
                        format!("the topic counter went from {counter} down to {n}"),
                    );
                }
                Write::Counter(n) => counter = *n,
                Write::Topic {
                    num,
                    topic: Some(t),
                }
                | Write::Deleted {
                    num,
                    topic: Some(t),
                } => {
                    let is_record = matches!(write, Write::Topic { .. });
                    if is_record && deleted.contains(num) {
                        return fail(
                            i,
                            format!("t/{} is written again after it was deleted", num.0),
                        );
                    }
                    let first = owner.entry(*num).or_insert((t.topic_id, t.name.clone()));
                    if *first != (t.topic_id, t.name.clone()) {
                        return fail(
                            i,
                            format!(
                                "number {} named {} ({}) and now {} ({})",
                                num.0,
                                first.1,
                                short(&first.0),
                                t.name,
                                short(&t.topic_id)
                            ),
                        );
                    }
                    if !is_record {
                        deleted.insert(*num);
                    }
                }
                _ => {}
            }
        }
        // The counter and the record of a create are one commit, so a record past the counter
        // was numbered by something else.
        let past = commit.writes.iter().find_map(|w| match w {
            Write::Topic {
                num,
                topic: Some(_),
            } if num.0 > counter => Some(num.0),
            _ => None,
        });
        if let Some(num) = past {
            return fail(i, format!("t/{num} is past the topic counter {counter}"));
        }
    }
    Vec::new()
}

/// Of several creates of one name, at most one makes each topic, and only a missing name is
/// created.
///
/// Every commit that puts a name key finds the name free. Every create answered `NONE` made a
/// topic of that name and that id, and no two are answered `NONE` for one topic. Every create
/// answered `TOPIC_ALREADY_EXISTS` ran while a topic of that name existed. Every topic the table
/// made was made by a call that may have made it, started before the commit was sent: a create
/// of that name answered `NONE` with that id, or not answered, or answered
/// `REQUEST_TIMED_OUT`; or a Metadata that may auto-create the name and answered it
/// `UNKNOWN_TOPIC_OR_PARTITION` or `LEADER_NOT_AVAILABLE`, or not at all. Any other answer is a
/// refusal, so a topic made under it is a create reported as failed.
pub fn one_create_wins(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let mut catalog = Catalog::default();
    let mut made: BTreeMap<[u8; 16], String> = BTreeMap::new();
    for (i, commit) in history.commits.iter().enumerate() {
        for write in &commit.writes {
            if let Write::Name {
                name,
                num: Some(num),
            } = write
                && let Some(old) = catalog.names.get(name)
            {
                found.push(Violation::new(
                    ONE_CREATE,
                    format!(
                        "commit {i} created {name} as number {} while it existed as number {}",
                        num.0, old.0
                    ),
                ));
            }
            if let Write::Topic { topic: Some(t), .. } = write
                && !made.contains_key(&t.topic_id)
            {
                made.insert(t.topic_id, t.name.clone());
                if !history
                    .events
                    .iter()
                    .any(|e| may_have_made(e, t, commit.sent_ms))
                {
                    found.push(Violation::new(
                        ONE_CREATE,
                        format!(
                            "commit {i} made {} ({}), and no call that may have made it explains it",
                            t.name,
                            short(&t.topic_id)
                        ),
                    ));
                }
            }
            catalog.apply(write);
        }
    }
    let timeline = Timeline::new(&history.commits);
    let mut claimed: BTreeMap<[u8; 16], usize> = BTreeMap::new();
    for (e, event) in history.events.iter().enumerate() {
        let (Op::Create { name, .. }, Some((error, id))) = (&event.op, topic_answer(event)) else {
            continue;
        };
        if error == 0 {
            if made.get(&id) != Some(name) {
                found.push(Violation::new(
                    ONE_CREATE,
                    format!(
                        "client {} was told it created {name} as {}, which the table never held",
                        event.client,
                        short(&id)
                    ),
                ));
            }
            if let Some(other) = claimed.insert(id, e) {
                found.push(Violation::new(
                    ONE_CREATE,
                    format!(
                        "two creates of {name} (calls {other} and {e}) were both answered NONE for {}",
                        short(&id)
                    ),
                ));
            }
        } else if error == code(ErrorCode::TopicAlreadyExists)
            && !timeline.some_state(event.start_ms, event.end_ms, |c| c.names.contains_key(name))
        {
            found.push(Violation::new(
                ONE_CREATE,
                format!(
                    "client {} at {}..{} ms was told {name} exists while it did not",
                    event.client, event.start_ms, event.end_ms
                ),
            ));
        }
    }
    found
}

/// Whether `event` may have made `topic` in a commit sent at `sent_ms`.
fn may_have_made(event: &Event, topic: &TopicRecord, sent_ms: u64) -> bool {
    let timed_out = code(ErrorCode::RequestTimedOut);
    let maybe = [
        code(ErrorCode::UnknownTopicOrPartition),
        code(ErrorCode::LeaderNotAvailable),
    ];
    let name = &topic.name;
    event.start_ms <= sent_ms
        && match (&event.op, &event.answer) {
            (
                Op::Create { name: n, .. },
                Answer::Topic {
                    error_code,
                    topic_id,
                },
            ) if n == name => {
                (*error_code == 0 && *topic_id == topic.topic_id) || *error_code == timed_out
            }
            (Op::Create { name: n, .. }, Answer::None(_)) => n == name,
            (
                Op::Metadata {
                    topics: Some(names),
                    allow_auto_create: true,
                },
                answer,
            ) => {
                names.contains(name)
                    && match answer {
                        Answer::Metadata { topics, .. } => topics
                            .iter()
                            .any(|t| t.name == *name && maybe.contains(&t.error_code)),
                        Answer::None(_) => true,
                        _ => false,
                    }
            }
            _ => false,
        }
}

/// A topic's partition count never goes down.
///
/// In the table, each topic number's partition count never falls. Of two Metadata answers for
/// one topic id, where the first call ended before the second started, the second has at least
/// as many partitions. A grow refused with `INVALID_PARTITIONS` ran while the topic had at least
/// the asked count.
pub fn partitions_only_grow(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let mut counts: BTreeMap<TopicNum, u32> = BTreeMap::new();
    for (i, commit) in history.commits.iter().enumerate() {
        for write in &commit.writes {
            if let Write::Topic {
                num,
                topic: Some(t),
            }
            | Write::Deleted {
                num,
                topic: Some(t),
            } = write
            {
                let before = counts.insert(*num, t.partitions).unwrap_or(0);
                if t.partitions < before {
                    found.push(Violation::new(
                        GROW,
                        format!(
                            "commit {i}: t/{} ({}) went from {before} to {} partitions",
                            num.0, t.name, t.partitions
                        ),
                    ));
                }
            }
        }
    }
    let mut seen: BTreeMap<[u8; 16], Vec<(u64, u64, usize)>> = BTreeMap::new();
    for event in &history.events {
        if let Answer::Metadata { topics, .. } = &event.answer {
            for t in topics.iter().filter(|t| t.error_code == 0) {
                let count = t.partitions.len();
                seen.entry(t.topic_id)
                    .or_default()
                    .push((event.start_ms, event.end_ms, count));
            }
        }
    }
    for (id, answers) in &seen {
        for (_, end, count) in answers {
            let fewer = answers.iter().find(|(s, _, c)| s > end && c < count);
            if let Some((start, _, less)) = fewer {
                found.push(Violation::new(
                    GROW,
                    format!(
                        "{} had {count} partitions in an answer by {end} ms and {less} in one asked at {start} ms",
                        short(id)
                    ),
                ));
            }
        }
    }
    let timeline = Timeline::new(&history.commits);
    for event in &history.events {
        let (Op::Grow { name, partitions }, Some((error, _))) = (&event.op, topic_answer(event))
        else {
            continue;
        };
        let had = |c: &Catalog| c.by_name(name).is_some_and(|t| t.partitions >= *partitions);
        if error == code(ErrorCode::InvalidPartitions)
            && !timeline.some_state(event.start_ms, event.end_ms, had)
        {
            found.push(Violation::new(
                GROW,
                format!(
                    "client {} was refused growing {name} to {partitions} at {}..{} ms, but it had fewer",
                    event.client, event.start_ms, event.end_ms
                ),
            ));
        }
    }
    found
}

/// A topic that was deleted is not found by name or by id again, and a topic created later under
/// the same name has a new number and a new id.
///
/// From the commit that deletes topic `n`, no name key or id key points at `n`, `t/{n}` is not
/// written again, and the deleted id names no topic again. No call that starts after a delete
/// was answered `NONE` is answered that topic's id.
pub fn deleted_topics_stay_deleted(history: &History) -> Vec<Violation> {
    let mut found = Vec::new();
    let mut catalog = Catalog::default();
    let mut gone: BTreeMap<TopicNum, [u8; 16]> = BTreeMap::new();
    for (i, commit) in history.commits.iter().enumerate() {
        for write in &commit.writes {
            catalog.apply(write);
            if let Write::Deleted {
                num,
                topic: Some(t),
            } = write
            {
                gone.insert(*num, t.topic_id);
            }
        }
        for (num, id) in &gone {
            let pointed = catalog
                .names
                .iter()
                .find(|(_, n)| *n == num)
                .map(|(k, _)| k.clone());
            let problem = if let Some(name) = pointed {
                Some(format!("tn/{name} still points at the deleted t/{}", num.0))
            } else if catalog.ids.values().any(|n| n == num) {
                Some(format!("an id key still points at the deleted t/{}", num.0))
            } else if catalog.topics.contains_key(num) {
                Some(format!("the deleted t/{} is back", num.0))
            } else if catalog.ids.contains_key(id) {
                Some(format!("the deleted id {} names a topic again", short(id)))
            } else {
                None
            };
            if let Some(problem) = problem {
                found.push(Violation::new(
                    DELETED,
                    format!("after commit {i}: {problem}"),
                ));
                return found;
            }
        }
    }
    let deletes = history
        .events
        .iter()
        .filter_map(|e| match (&e.op, topic_answer(e)) {
            (Op::Delete { .. } | Op::DeleteById { .. }, Some((0, id))) if id != [0; 16] => {
                Some((e.end_ms, id))
            }
            _ => None,
        });
    let deletes: Vec<(u64, [u8; 16])> = deletes.collect();
    for event in &history.events {
        let Answer::Metadata { topics, .. } = &event.answer else {
            continue;
        };
        for topic in topics.iter().filter(|t| t.error_code == 0) {
            if let Some((at, _)) = deletes
                .iter()
                .find(|(at, id)| *id == topic.topic_id && *at < event.start_ms)
            {
                found.push(Violation::new(
                    DELETED,
                    format!(
                        "client {} was answered {} ({}) at {} ms, deleted by {at} ms",
                        event.client,
                        topic.name,
                        short(&topic.topic_id),
                        event.start_ms
                    ),
                ));
            }
        }
    }
    found
}

/// No call is answered `UNKNOWN_SERVER_ERROR`, which clients do not retry: a broker answers it
/// only when a stored value is corrupt or pulicat refused a call, and neither is expected here.
///
/// Read in the answer of every create, delete and grow, every topic of every Metadata answer,
/// every coordinator answer, every producer id answer and every answer to a `DeleteRecords` or to a
/// group request.
pub fn no_unknown_server_errors(history: &History) -> Vec<Violation> {
    let failed = code(ErrorCode::UnknownServerError);
    let mut found = Vec::new();
    for event in &history.events {
        let codes = match &event.answer {
            Answer::Topic { error_code, .. }
            | Answer::Coordinator { error_code, .. }
            | Answer::ProducerId { error_code, .. }
            | Answer::Produced { error_code, .. }
            | Answer::Joined { error_code, .. }
            | Answer::Synced { error_code, .. }
            | Answer::Beat { error_code }
            | Answer::RecordsDeleted { error_code, .. }
            | Answer::Listing { error_code, .. } => vec![*error_code],
            Answer::Metadata { topics, .. } => topics.iter().map(|t| t.error_code).collect(),
            Answer::Fetched(fetched) => vec![fetched.error_code],
            Answer::Listed(listed) => vec![listed.error_code],
            Answer::GroupCodes { error_code, codes } => [vec![*error_code], codes.clone()].concat(),
            Answer::OffsetsFetched {
                error_code,
                offsets,
            } => {
                let each = offsets.iter().map(|o| o.error_code);
                std::iter::once(*error_code).chain(each).collect()
            }
            Answer::Described(groups) => groups.iter().map(|g| g.error_code).collect(),
            Answer::Cluster { .. } | Answer::None(_) => Vec::new(),
        };
        if codes.contains(&failed) {
            found.push(Violation::new(
                SERVER_ERRORS,
                format!(
                    "client {} at {}..{} ms was answered UNKNOWN_SERVER_ERROR by node {} to {:?}",
                    event.client, event.start_ms, event.end_ms, event.broker.0, event.op
                ),
            ));
        }
    }
    found
}
