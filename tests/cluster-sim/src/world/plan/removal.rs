//! The client of a run that removes records: it creates two topics that keep their records for a
//! short time or up to a few bytes, produces to them, reads them, and now and then deletes the
//! records of a topic before an offset. It has a host of its own for its script, its producer and
//! its consumer, and all of it is drawn from a stream of its own, so that what the other clients
//! of a seed are told to do stays as it is.
use super::{DELETE_AGAIN_MS, NAMES, PRODUCE_UNTIL_MS, QUIET_FROM_MS, RUN_MS};
use crate::history::Op;
use crate::rng::{Rng, derive};
use crate::world::{Consumer, FETCH_MEMORY, Layout, Planned, Producer, Scripted, Stall};
use mds_kafka_broker_core::ids::{NodeId, Zone};
use mds_kafka_broker_core::retention::Retention;

/// The topics it creates: the first keeps its records for a while, the second a number of bytes.
const TOPICS: [&str; 2] = ["rt0", "rt1"];

/// Until when it deletes records of the topics of the other clients while those still work. What
/// is produced to them later stays until its consumers have read it.
const OTHERS_UNTIL_MS: u64 = 70_000;

/// The partitions of any topic that producers send to: their keys are below this.
const PARTITIONS: i32 = 3;

/// Its scripted client, its producer and its consumer.
const CLIENT: usize = 8;
const PRODUCER: usize = 6;
const CONSUMER: usize = 3;

/// Everything it does in one seed.
pub(super) struct Removal {
    pub script: Vec<Scripted>,
    pub producer: Producer,
    pub consumer: Consumer,
}

pub(super) fn draw(seed: u64, layout: &Layout, nodes: &[NodeId]) -> Removal {
    let mut rng = Rng::new(derive(seed, 0x7265_6d6f));
    let zones: Vec<Zone> = layout.zones.iter().map(|(z, _)| z.clone()).collect();
    let mut bootstrap = nodes.to_vec();
    bootstrap.rotate_left(usize::try_from(rng.below(nodes.len() as u64)).unwrap_or(0));
    let script = script(&mut rng, nodes);
    let (zone, fills) = (rng.pick(&zones).clone(), fills(seed));
    let mut batches = batches(&mut rng);
    batches.extend(large_batches(&fills));
    batches.sort_by_key(|batch| batch.at_ms);
    Removal {
        script,
        producer: Producer {
            index: PRODUCER,
            zone: Some(zone),
            bootstrap: bootstrap.clone(),
            idempotent: true,
            acks: -1,
            elsewhere: 10,
            batches,
            stalls: fills,
            until_ms: RUN_MS - 5_000,
        },
        consumer: Consumer {
            index: CONSUMER,
            zone: Some(rng.pick(&zones).clone()),
            bootstrap,
            topics: TOPICS.map(String::from).to_vec(),
            stalls: Vec::new(),
            from_ms: rng.range(2_000, 4_000),
            until_ms: QUIET_FROM_MS - 2_000,
            elsewhere: 10,
            group: None,
        },
    }
}

/// Every 8 to 11 s, from just after every record is first deleted, its producer closes the produce
/// gates or the fetch gates of the brokers for a while. Drawn from a stream of its own, so that
/// what else it does stays as it is.
fn fills(seed: u64) -> Vec<(u64, Stall)> {
    let mut rng = Rng::new(derive(seed, 0x6669_6c6c));
    let mut fills = Vec::new();
    let mut at_ms = QUIET_FROM_MS + rng.range(1_000, 6_000);
    while at_ms < RUN_MS - 15_000 {
        let gate = *rng.pick(&[Stall::FillProduceGate, Stall::FillFetchGate]);
        fills.push((at_ms, gate));
        at_ms += rng.range(8_000, 11_000);
    }
    fills
}

/// A batch as large as all the records a broker may hold, a second before each time the producer
/// fills the fetch gates. It is of the topic that keeps its records for a short time.
fn large_batches(fills: &[(u64, Stall)]) -> impl Iterator<Item = Planned> {
    let fetched = fills
        .iter()
        .filter(|(_, gate)| *gate == Stall::FillFetchGate);
    fetched.map(|(at_ms, _)| Planned {
        at_ms: at_ms - 1_000,
        topic: TOPICS[0].to_owned(),
        key: 0,
        records: 1,
        value_bytes: u32::try_from(FETCH_MEMORY).unwrap_or(0),
    })
}

/// A batch every 150 to 450 ms, and once the other producers have stopped one every 2 to 5 s.
fn batches(rng: &mut Rng) -> Vec<Planned> {
    let mut batches = Vec::new();
    let mut at_ms = rng.range(3_000, 4_000);
    while at_ms < RUN_MS - 10_000 {
        batches.push(Planned {
            at_ms,
            topic: (*rng.pick(&TOPICS)).to_owned(),
            key: u32::try_from(rng.below(3)).unwrap_or(0),
            records: u32::try_from(rng.range(1, 3)).unwrap_or(1),
            value_bytes: u32::try_from(rng.range(64, 1_024)).unwrap_or(64),
        });
        at_ms += if at_ms < PRODUCE_UNTIL_MS {
            rng.range(150, 450)
        } else {
            rng.range(2_000, 5_000)
        };
    }
    batches
}

/// It creates its topics. Then, every second or so while the others work, it deletes records of
/// one topic, first of any client and at last only of its own: mostly those before an offset well
/// behind the end, and now and then all there are. Once the consumers have stopped it deletes every
/// record of every topic, so that all the files of the run so far are dead, and those of its fenced
/// runs with them. Once the faults of the jobs are over it does so again, for the runs these ended.
fn script(rng: &mut Rng, nodes: &[NodeId]) -> Vec<Scripted> {
    let mut script = Vec::new();
    let mut step = |rng: &mut Rng, at_ms: u64, op: Op| {
        script.push(Scripted {
            at_ms,
            client: CLIENT,
            zone: None,
            connect_to: *rng.pick(nodes),
            op,
            by_id: false,
        });
    };
    let kept = [
        (Some(rng.range(3_000, 10_000)), None),
        (None, Some(rng.range(4, 16) * 1_024)),
    ];
    for at_ms in [1_200, 2_200, 3_200] {
        for (topic, (ms, bytes)) in TOPICS.iter().zip(kept) {
            let create = Op::Create {
                name: (*topic).to_owned(),
                partitions: 3,
                retention: Some(Retention { ms, bytes }),
            };
            step(rng, at_ms, create);
        }
    }
    let topics: Vec<&str> = [&NAMES[..], &super::groups::TOPICS, &TOPICS].concat();
    let delete = |topic: &str, partition: i32, offset: i64| Op::DeleteRecords {
        topic: topic.to_owned(),
        partition,
        offset,
    };
    let mut at_ms = rng.range(5_000, 7_000);
    while at_ms < QUIET_FROM_MS - 10_000 {
        let topic = *rng.pick(&topics);
        let all = rng.percent(10);
        if at_ms < OTHERS_UNTIL_MS || TOPICS.contains(&topic) {
            for partition in 0..PARTITIONS {
                // Most partitions get more than one record a second, so their end is past this.
                let offset = i64::try_from(rng.range(1, at_ms / 1_000)).unwrap_or(1);
                let offset = if all { -1 } else { offset };
                step(rng, at_ms, delete(topic, partition, offset));
            }
        }
        at_ms += rng.range(500, 2_000);
    }
    // A call to a broker that restarted since the last one finds its connection closed, and is
    // lost. So the last calls are made twice.
    for at_ms in [QUIET_FROM_MS, DELETE_AGAIN_MS, DELETE_AGAIN_MS + 2_000] {
        for topic in &topics {
            for partition in 0..PARTITIONS {
                step(rng, at_ms, delete(topic, partition, -1));
            }
        }
    }
    script
}
