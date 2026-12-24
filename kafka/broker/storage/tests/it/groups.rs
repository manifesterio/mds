use crate::common::{EPOCH_MS, Fake, Step, counting};
use bytes::Bytes;
use mds_kafka_broker_core::cluster::Broker;
use mds_kafka_broker_core::group::{CommittedOffset, GroupRecord, MemberRecord, Write};
use mds_kafka_broker_core::ids::{GroupNum, MemberId, NodeId, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_storage::groups::{GroupTable, Hold, Loaded, StoredOffset, WriteError, Wrote};
use mds_kafka_broker_storage::kv::{Consistency, Entry, Kv, StoreError};
use mds_kafka_broker_storage::values::{
    DeletedGroupValue, GroupFenceValue, GroupValue, encode_counter,
};
use prost::Message as _;
use pulicat_proto::v1::op;
use std::time::Duration;
use tokio::time::sleep;

const RETRY_FOR: Duration = Duration::from_secs(3);
const NAME: &str = "payments-svc";

fn broker(node: i32, run: u64) -> Broker {
    Broker {
        node_id: NodeId(node),
        run: RunId(run),
        host: "broker".to_owned(),
        port: 9092,
        zone: None,
        heartbeat_ms: 0,
    }
}

/// A table over a connection of its own, as one broker has, and the broker that owns through it.
fn owner(fake: &Fake, node: i32) -> (GroupTable, Broker) {
    let kv = fake.kv(RETRY_FOR, counting());
    (GroupTable::new(kv), broker(node, 1))
}

fn record(stable: bool, generation: i32) -> GroupRecord {
    GroupRecord {
        stable,
        generation,
        protocol_type: "consumer".to_owned(),
        protocol: "range".to_owned(),
        leader: "m0".to_owned(),
        state_ms: 5,
    }
}

fn member(id: &str, size: usize) -> MemberRecord {
    MemberRecord {
        id: MemberId(id.to_owned()),
        instance_id: None,
        client_id: "client".to_owned(),
        host: "/10.0.0.1".to_owned(),
        session_ms: 10_000,
        rebalance_ms: 30_000,
        subscription: Bytes::from(vec![1; size]),
        assignment: Bytes::from(vec![2; size]),
    }
}

fn members(count: usize, size: usize) -> Vec<MemberRecord> {
    (0..count)
        .map(|i| member(&format!("m{i:04}"), size))
        .collect()
}

fn generation(generation: i32, members: Vec<MemberRecord>) -> Write {
    Write::Generation {
        record: record(true, generation),
        members,
    }
}

fn at(partition: u32) -> TopicPartition {
    TopicPartition {
        topic: TopicNum(17),
        partition,
    }
}

fn offset(offset: i64) -> CommittedOffset {
    CommittedOffset {
        offset,
        leader_epoch: Some(3),
        metadata: "meta".to_owned(),
        commit_ms: 100,
        expire_ms: Some(200),
    }
}

async fn wrote(table: &GroupTable, hold: Hold, write: &Write) -> Wrote {
    table.write(NAME, hold, write).await.unwrap()
}

/// A new group written by `table`'s owner.
async fn created(table: &GroupTable, owner: &Broker) -> Loaded {
    table.create(NAME, owner).await.unwrap()
}

async fn snapshot(fake: &Fake) -> Vec<Entry> {
    let kv = fake.kv(RETRY_FOR, counting());
    kv.scan_all(b"", Consistency::Linearizable).await.unwrap()
}

async fn keys_under(kv: &Kv, prefix: &str) -> Vec<String> {
    let found = kv
        .scan_all(prefix.as_bytes(), Consistency::Linearizable)
        .await
        .unwrap();
    found
        .into_iter()
        .map(|e| String::from_utf8(e.key).unwrap())
        .collect()
}

fn ids(members: &[MemberRecord]) -> Vec<&str> {
    members.iter().map(|m| m.id.0.as_str()).collect()
}

#[tokio::test(start_paused = true)]
async fn the_first_create_gives_number_1_and_writes_the_group() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 4);
    let loaded = table
        .create(
            NAME,
            &Broker {
                run: RunId(9),
                ..owner
            },
        )
        .await
        .unwrap();
    assert_eq!(loaded.hold.num, GroupNum(1));
    assert_eq!(loaded.members, []);
    assert!(!loaded.record.stable && loaded.record.generation == 0);
    assert_eq!(fake.value(b"groups"), Some(encode_counter(1)));
    assert_eq!(fake.value(b"gn/payments-svc").as_deref(), Some(&b"1"[..]));
    let stored = GroupValue::decode(fake.value(b"g/1").unwrap().as_slice()).unwrap();
    assert_eq!(stored, GroupValue::from_record(NAME, &loaded.record));
    assert_eq!((stored.stable, stored.generation), (false, 0));
    assert_eq!(stored.protocol_type, "");
    let fence = GroupFenceValue::decode(fake.value(b"ge/1").unwrap().as_slice()).unwrap();
    assert_eq!((fence.node_id, fence.run), (4, 9));
    assert!(fence.load_ms >= EPOCH_MS);
    let fence_version = fake.version(b"ge/1");
    assert_eq!(fence_version, fake.version(b"groups"), "one transaction");
    let probe = Write::DeleteOffsets(vec![]);
    assert_eq!(wrote(&table, loaded.hold, &probe).await, Wrote::Committed);
}

#[tokio::test(start_paused = true)]
async fn a_create_goes_on_from_the_counter() {
    let fake = Fake::default();
    fake.put(b"groups", &encode_counter(8));
    let (table, owner) = owner(&fake, 1);
    assert_eq!(created(&table, &owner).await.hold.num, GroupNum(9));
    assert_eq!(fake.value(b"groups"), Some(encode_counter(9)));
}

#[tokio::test(start_paused = true)]
async fn two_names_get_two_numbers() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let first = table.create("a", &owner).await.unwrap();
    let second = table.create("b", &owner).await.unwrap();
    assert_eq!(
        (first.hold.num, second.hold.num),
        (GroupNum(1), GroupNum(2))
    );
}

#[tokio::test(start_paused = true)]
async fn a_create_of_a_name_that_has_a_group_loads_it() {
    let fake = Fake::default();
    let (a, owner_a) = owner(&fake, 1);
    let (b, owner_b) = owner(&fake, 2);
    let first = created(&a, &owner_a).await;
    wrote(&a, first.hold, &generation(1, members(2, 10))).await;
    let second = created(&b, &owner_b).await;
    assert_eq!(second.hold.num, first.hold.num);
    assert_eq!(second.record, record(true, 1));
    assert_eq!(ids(&second.members), ["m0000", "m0001"]);
    assert_eq!(fake.value(b"groups"), Some(encode_counter(1)));
    let probe = Write::DeleteOffsets(vec![]);
    assert_eq!(wrote(&a, first.hold, &probe).await, Wrote::Fenced);
    assert_eq!(wrote(&b, second.hold, &probe).await, Wrote::Committed);
}

#[tokio::test(start_paused = true)]
async fn a_load_of_an_unknown_name_writes_nothing() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    assert_eq!(table.load("nobody", &owner).await.unwrap(), None);
    assert!(fake.submits().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_load_reads_the_visible_generation_and_deletes_every_other_member_key() {
    let fake = Fake::default();
    let (a, owner_a) = owner(&fake, 1);
    let (b, owner_b) = owner(&fake, 2);
    let first = created(&a, &owner_a).await;
    wrote(&a, first.hold, &generation(8, members(3, 10))).await;
    fake.put(b"gm/1/7/old", b"x");
    fake.put(b"gm/1/9/stray", b"x");
    fake.put(b"gm/1/80/stray", b"x");
    let loaded = b.load(NAME, &owner_b).await.unwrap().unwrap();
    assert_eq!(loaded.hold.num, first.hold.num);
    assert_eq!(loaded.record, record(true, 8));
    assert_eq!(loaded.members, members(3, 10));
    let kv = fake.kv(RETRY_FOR, counting());
    assert_eq!(
        keys_under(&kv, "gm/1/").await,
        ["gm/1/8/m0000", "gm/1/8/m0001", "gm/1/8/m0002"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_load_of_an_empty_group_has_no_members_and_deletes_every_member_key() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let held = created(&table, &owner).await.hold;
    let empty = Write::Empty {
        record: record(false, 4),
    };
    wrote(&table, held, &empty).await;
    fake.put(b"gm/1/3/old", b"x");
    fake.put(b"gm/1/4/stray", b"x");
    let loaded = table.load(NAME, &owner).await.unwrap().unwrap();
    assert_eq!(loaded.record, record(false, 4));
    assert_eq!(loaded.members, []);
    let kv = fake.kv(RETRY_FOR, counting());
    assert_eq!(keys_under(&kv, "gm/1/").await, Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn a_load_of_a_named_group_without_a_fence_is_corrupt() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    created(&table, &owner).await;
    fake.delete(b"ge/1");
    let outcome = table.load(NAME, &owner).await;
    assert!(
        matches!(outcome, Err(StoreError::Corrupt { .. })),
        "{outcome:?}"
    );
    assert_eq!(fake.value(b"ge/1"), None);
}

#[tokio::test(start_paused = true)]
async fn a_load_of_a_group_deleted_while_it_reads_finds_none() {
    let fake = Fake::default();
    let (a, owner_a) = owner(&fake, 1);
    let (b, owner_b) = owner(&fake, 2);
    let held = created(&a, &owner_a).await.hold;
    fake.lag(Duration::from_millis(100));
    let load = tokio::spawn(async move { b.load(NAME, &owner_b).await });
    sleep(Duration::from_millis(50)).await;
    assert_eq!(wrote(&a, held, &Write::DeleteGroup).await, Wrote::Committed);
    let outcome = load.await.unwrap();
    assert!(matches!(outcome, Ok(None)), "{outcome:?}");
    assert_eq!(fake.value(b"ge/1"), None);
}

/// Every call is answered 100 ms after it is served, and the old owner starts its write of
/// generation 8 at a later moment of the new owner's load each round, so that it lands before,
/// within and after the load. Whichever way it goes, the new owner holds what the table holds.
#[tokio::test(start_paused = true)]
async fn a_load_holds_what_the_table_holds_whenever_the_old_owner_writes() {
    let mut outcomes = Vec::new();
    for round in 0..12 {
        let fake = Fake::default();
        let (a, owner_a) = owner(&fake, 1);
        let (b, owner_b) = owner(&fake, 2);
        let held = created(&a, &owner_a).await.hold;
        wrote(&a, held, &generation(7, members(2, 10))).await;
        fake.lag(Duration::from_millis(100));
        let load = tokio::spawn(async move { b.load(NAME, &owner_b).await.unwrap().unwrap() });
        sleep(Duration::from_millis(10 + 25 * round)).await;
        let outcome = wrote(&a, held, &generation(8, members(3, 10))).await;
        let loaded = load.await.unwrap();
        fake.lag(Duration::ZERO);
        let visible = if outcome == Wrote::Committed { 8 } else { 7 };
        assert_eq!(loaded.record.generation, visible, "round {round}");
        let (c, owner_c) = owner(&fake, 3);
        let fresh = c.load(NAME, &owner_c).await.unwrap().unwrap();
        assert_eq!(
            (loaded.record, loaded.members),
            (fresh.record, fresh.members),
            "round {round}"
        );
        outcomes.push(outcome);
    }
    assert!(outcomes.contains(&Wrote::Committed) && outcomes.contains(&Wrote::Fenced));
}

fn every_write() -> Vec<Write> {
    vec![
        generation(2, members(3, 10)),
        Write::Empty {
            record: record(false, 2),
        },
        Write::Replaced {
            record: record(true, 1),
            old: vec![MemberId("m0000".to_owned())],
            new: member("m0009", 10),
        },
        Write::Offsets(vec![(at(0), offset(5))]),
        Write::DeleteOffsets(vec![at(0)]),
        Write::DeleteGroup,
    ]
}

#[tokio::test(start_paused = true)]
async fn a_hold_that_another_broker_replaced_writes_nothing() {
    let fake = Fake::default();
    let (a, owner_a) = owner(&fake, 1);
    let (b, owner_b) = owner(&fake, 2);
    let first = created(&a, &owner_a).await;
    wrote(&a, first.hold, &generation(1, members(2, 10))).await;
    let second = b.load(NAME, &owner_b).await.unwrap().unwrap();
    let before = snapshot(&fake).await;
    for write in every_write() {
        assert_eq!(
            wrote(&a, first.hold, &write).await,
            Wrote::Fenced,
            "{write:?}"
        );
        assert_eq!(snapshot(&fake).await, before, "{write:?}");
    }
    let offsets = Write::Offsets(vec![(at(0), offset(5))]);
    assert_eq!(wrote(&b, second.hold, &offsets).await, Wrote::Committed);
}

#[tokio::test(start_paused = true)]
async fn the_same_owner_loading_again_fences_its_first_hold() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let first = created(&table, &owner).await;
    let second = table.load(NAME, &owner).await.unwrap().unwrap();
    let probe = Write::DeleteOffsets(vec![]);
    assert_eq!(wrote(&table, first.hold, &probe).await, Wrote::Fenced);
    assert_eq!(wrote(&table, second.hold, &probe).await, Wrote::Committed);
}

#[tokio::test(start_paused = true)]
async fn a_generation_replaces_the_one_before() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let held = created(&table, &owner).await.hold;
    wrote(&table, held, &generation(7, members(2, 10))).await;
    let write = generation(8, members(3, 10));
    assert_eq!(wrote(&table, held, &write).await, Wrote::Committed);
    let kv = fake.kv(RETRY_FOR, counting());
    assert_eq!(keys_under(&kv, "gm/1/8/").await.len(), 3);
    assert_eq!(keys_under(&kv, "gm/1/7/").await, Vec::<String>::new());
    let stored = GroupValue::decode(fake.value(b"g/1").unwrap().as_slice()).unwrap();
    assert_eq!(stored.generation, 8);
    let loaded = table.load(NAME, &owner).await.unwrap().unwrap();
    assert_eq!(loaded.members, members(3, 10));
}

fn ops_of(fake: &Fake, from: usize) -> Vec<Vec<pulicat_proto::v1::Op>> {
    fake.submits().split_off(from)
}

#[tokio::test(start_paused = true)]
async fn a_generation_of_250_members_takes_several_transactions_that_each_check_the_fence() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let held = created(&table, &owner).await.hold;
    wrote(&table, held, &generation(1, members(5, 10))).await;
    let sent = fake.submits().len();
    wrote(&table, held, &generation(2, members(250, 10))).await;
    let pages = ops_of(&fake, sent);
    assert!(pages.len() >= 3, "{} transactions", pages.len());
    for page in &pages {
        assert!(page.len() <= 99, "{} operations", page.len());
        assert!(matches!(page[0].op, Some(op::Op::Check(_))));
    }
    let kv = fake.kv(RETRY_FOR, counting());
    assert_eq!(keys_under(&kv, "gm/1/1/").await, Vec::<String>::new());
    let loaded = table.load(NAME, &owner).await.unwrap().unwrap();
    assert_eq!(loaded.members, members(250, 10));
}

#[tokio::test(start_paused = true)]
async fn large_members_split_a_generation_by_size() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let held = created(&table, &owner).await.hold;
    let sent = fake.submits().len();
    let all = members(12, 30 * 1024);
    assert_eq!(
        wrote(&table, held, &generation(1, all.clone())).await,
        Wrote::Committed
    );
    let pages = ops_of(&fake, sent);
    assert!(pages.len() >= 3, "{} transactions", pages.len());
    for page in &pages {
        let bytes: usize = page.iter().map(prost::Message::encoded_len).sum();
        assert!(bytes <= 300 * 1024, "{bytes} bytes");
    }
    let loaded = table.load(NAME, &owner).await.unwrap().unwrap();
    assert_eq!(loaded.members, all);
}

#[tokio::test(start_paused = true)]
async fn a_generation_deletes_the_member_keys_of_every_other_generation() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let held = created(&table, &owner).await.hold;
    wrote(&table, held, &generation(8, members(2, 10))).await;
    fake.put(b"gm/1/7/old", b"x");
    let write = generation(9, members(3, 10));
    assert_eq!(wrote(&table, held, &write).await, Wrote::Committed);
    let kv = fake.kv(RETRY_FOR, counting());
    assert_eq!(
        keys_under(&kv, "gm/1/").await,
        ["gm/1/9/m0000", "gm/1/9/m0001", "gm/1/9/m0002"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_member_of_70_kib_writes_nothing() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let held = created(&table, &owner).await.hold;
    wrote(&table, held, &generation(1, members(2, 10))).await;
    let before = snapshot(&fake).await;
    let sent = fake.submits().len();
    let mut all = members(2, 10);
    all.push(member("m9999", 35 * 1024));
    let outcome = table.write(NAME, held, &generation(2, all)).await;
    assert!(matches!(outcome, Err(WriteError::TooLarge)), "{outcome:?}");
    assert_eq!(snapshot(&fake).await, before);
    assert_eq!(fake.submits().len(), sent, "nothing was sent");
}

#[tokio::test(start_paused = true)]
async fn a_fenced_generation_stops_at_its_first_transaction() {
    let fake = Fake::default();
    let (a, owner_a) = owner(&fake, 1);
    let (b, owner_b) = owner(&fake, 2);
    let held = created(&a, &owner_a).await.hold;
    wrote(&a, held, &generation(1, members(2, 10))).await;
    b.load(NAME, &owner_b).await.unwrap().unwrap();
    let sent = fake.submits().len();
    let outcome = wrote(&a, held, &generation(2, members(250, 10))).await;
    assert_eq!(outcome, Wrote::Fenced);
    assert_eq!(fake.submits().len(), sent + 1);
    let stored = GroupValue::decode(fake.value(b"g/1").unwrap().as_slice()).unwrap();
    assert_eq!(stored.generation, 1);
}

#[tokio::test(start_paused = true)]
async fn an_empty_write_keeps_the_protocol_type_and_drops_the_members() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let held = created(&table, &owner).await.hold;
    wrote(&table, held, &generation(5, members(3, 10))).await;
    let empty = Write::Empty {
        record: GroupRecord {
            leader: String::new(),
            protocol: String::new(),
            ..record(false, 6)
        },
    };
    assert_eq!(wrote(&table, held, &empty).await, Wrote::Committed);
    let stored = GroupValue::decode(fake.value(b"g/1").unwrap().as_slice()).unwrap();
    assert_eq!((stored.stable, stored.generation), (false, 6));
    assert_eq!(stored.protocol_type, "consumer");
    let kv = fake.kv(RETRY_FOR, counting());
    assert_eq!(keys_under(&kv, "gm/1/").await, Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn a_replaced_member_swaps_its_key_in_the_same_generation() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let held = created(&table, &owner).await.hold;
    wrote(&table, held, &generation(3, members(3, 10))).await;
    // The member may be stored under either old id; only m0001 is.
    let replaced = Write::Replaced {
        record: record(true, 3),
        old: vec![MemberId("m0001".to_owned()), MemberId("m0005".to_owned())],
        new: member("m0009", 10),
    };
    assert_eq!(wrote(&table, held, &replaced).await, Wrote::Committed);
    let loaded = table.load(NAME, &owner).await.unwrap().unwrap();
    assert_eq!(loaded.record.generation, 3);
    assert_eq!(ids(&loaded.members), ["m0000", "m0002", "m0009"]);
}

#[tokio::test(start_paused = true)]
async fn offsets_are_read_back_as_they_were_written() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let num = {
        let held = created(&table, &owner).await.hold;
        let bare = CommittedOffset {
            leader_epoch: None,
            expire_ms: None,
            metadata: String::new(),
            ..offset(9)
        };
        let write = Write::Offsets(vec![(at(0), offset(5)), (at(1), bare.clone())]);
        assert_eq!(wrote(&table, held, &write).await, Wrote::Committed);
        held.num
    };
    let read = table.offsets(num, None).await.unwrap();
    let got: Vec<_> = read.iter().map(|s| (s.at, s.offset.clone())).collect();
    let bare = CommittedOffset {
        leader_epoch: None,
        expire_ms: None,
        metadata: String::new(),
        ..offset(9)
    };
    assert_eq!(got, [(at(0), offset(5)), (at(1), bare)]);
    assert_eq!(read[0].version, fake.version(b"go/1/17/0").unwrap());
}

#[tokio::test(start_paused = true)]
async fn many_offsets_with_a_repeated_partition_are_all_written_and_the_later_one_wins() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let held = created(&table, &owner).await.hold;
    let mut list: Vec<_> = (0..250).map(|p| (at(p), offset(i64::from(p)))).collect();
    list.push((at(7), offset(777)));
    assert_eq!(
        wrote(&table, held, &Write::Offsets(list)).await,
        Wrote::Committed
    );
    let read = table.offsets(held.num, None).await.unwrap();
    assert_eq!(read.len(), 250);
    let seventh = read.iter().find(|s| s.at == at(7)).unwrap();
    assert_eq!(seventh.offset.offset, 777);
    assert!(fake.submits().iter().all(|page| page.len() <= 99));
}

#[tokio::test(start_paused = true)]
async fn deleted_offsets_are_gone_and_deleting_again_succeeds() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let held = created(&table, &owner).await.hold;
    let list = (0..5).map(|p| (at(p), offset(1))).collect();
    wrote(&table, held, &Write::Offsets(list)).await;
    let gone = Write::DeleteOffsets(vec![at(1), at(3), at(3)]);
    assert_eq!(wrote(&table, held, &gone).await, Wrote::Committed);
    assert_eq!(wrote(&table, held, &gone).await, Wrote::Committed);
    let read = table.offsets(held.num, None).await.unwrap();
    let left: Vec<_> = read.iter().map(|s| s.at).collect();
    assert_eq!(left, [at(0), at(2), at(4)]);
}

#[tokio::test(start_paused = true)]
async fn asked_offsets_answer_only_the_partitions_that_have_one() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let held = created(&table, &owner).await.hold;
    let list = (0..300).step_by(2).map(|p| (at(p), offset(1))).collect();
    wrote(&table, held, &Write::Offsets(list)).await;
    let asked: Vec<_> = (0..250).map(at).collect();
    let read = table.offsets(held.num, Some(&asked)).await.unwrap();
    let got: Vec<_> = read.iter().map(|s| s.at.partition).collect();
    assert_eq!(got, (0..250).step_by(2).collect::<Vec<_>>());
    let reads = fake.transact_reads();
    assert_eq!(
        reads.iter().map(Vec::len).collect::<Vec<_>>(),
        [100, 100, 50]
    );
}

#[tokio::test(start_paused = true)]
async fn a_deleted_group_leaves_a_mark_and_its_name_gets_a_new_number() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let held = created(&table, &owner).await.hold;
    assert_eq!(
        wrote(&table, held, &Write::DeleteGroup).await,
        Wrote::Committed
    );
    for key in [&b"gn/payments-svc"[..], b"g/1", b"ge/1"] {
        assert_eq!(fake.value(key), None);
    }
    let mark = DeletedGroupValue::decode(fake.value(b"gd/1").unwrap().as_slice()).unwrap();
    assert_eq!(mark.name, NAME);
    assert!(mark.deleted_ms >= EPOCH_MS);
    assert_eq!(table.load(NAME, &owner).await.unwrap(), None);
    assert_eq!(created(&table, &owner).await.hold.num, GroupNum(2));
}

#[tokio::test(start_paused = true)]
async fn a_fenced_delete_of_a_group_deletes_nothing() {
    let fake = Fake::default();
    let (a, owner_a) = owner(&fake, 1);
    let (b, owner_b) = owner(&fake, 2);
    let held = created(&a, &owner_a).await.hold;
    b.load(NAME, &owner_b).await.unwrap().unwrap();
    let before = snapshot(&fake).await;
    assert_eq!(wrote(&a, held, &Write::DeleteGroup).await, Wrote::Fenced);
    assert_eq!(snapshot(&fake).await, before);
}

#[tokio::test(start_paused = true)]
async fn a_delete_of_a_group_whose_answer_was_lost_is_committed() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let held = created(&table, &owner).await.hold;
    fake.script([Step::Forget]);
    assert_eq!(
        wrote(&table, held, &Write::DeleteGroup).await,
        Wrote::Committed
    );
    assert!(fake.value(b"gd/1").is_some());
    assert_eq!(fake.value(b"ge/1"), None);
}

#[tokio::test(start_paused = true)]
async fn a_create_whose_answer_was_lost_gives_the_same_number() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    fake.script([Step::Pass, Step::Forget]);
    let loaded = created(&table, &owner).await;
    assert_eq!(loaded.hold.num, GroupNum(1));
    assert_eq!(fake.value(b"groups"), Some(encode_counter(1)));
    let probe = Write::DeleteOffsets(vec![]);
    assert_eq!(wrote(&table, loaded.hold, &probe).await, Wrote::Committed);
}

fn offsets_at(count: u32) -> Write {
    Write::Offsets((0..count).map(|p| (at(p), offset(i64::from(p)))).collect())
}

#[tokio::test(start_paused = true)]
async fn an_offset_committed_again_after_it_was_read_survives_an_expire_and_the_others_go() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let held = created(&table, &owner).await.hold;
    wrote(&table, held, &offsets_at(3)).await;
    let read = table.offsets(held.num, None).await.unwrap();
    let again = Write::Offsets(vec![(at(1), offset(99))]);
    wrote(&table, held, &again).await;
    assert_eq!(table.expire(held, &read).await.unwrap(), Wrote::Committed);
    let left = table.offsets(held.num, None).await.unwrap();
    let left: Vec<_> = left.iter().map(|s| (s.at, s.offset.offset)).collect();
    assert_eq!(left, [(at(1), 99)]);
}

#[tokio::test(start_paused = true)]
async fn an_expire_of_an_offset_that_is_already_gone_leaves_it_out_and_deletes_the_rest() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let held = created(&table, &owner).await.hold;
    wrote(&table, held, &offsets_at(4)).await;
    let read = table.offsets(held.num, None).await.unwrap();
    wrote(&table, held, &Write::DeleteOffsets(vec![at(0), at(3)])).await;
    assert_eq!(table.expire(held, &read).await.unwrap(), Wrote::Committed);
    assert!(table.offsets(held.num, None).await.unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_expire_of_250_offsets_takes_transactions_of_98_deletes_behind_the_fence_check() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let held = created(&table, &owner).await.hold;
    wrote(&table, held, &offsets_at(250)).await;
    let read = table.offsets(held.num, None).await.unwrap();
    let sent = fake.submits().len();
    assert_eq!(table.expire(held, &read).await.unwrap(), Wrote::Committed);
    let sizes: Vec<_> = ops_of(&fake, sent).iter().map(Vec::len).collect();
    assert_eq!(sizes, [99, 99, 55]);
    for page in ops_of(&fake, sent) {
        assert!(matches!(page[0].op, Some(op::Op::Check(_))));
    }
    assert!(table.offsets(held.num, None).await.unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_fenced_hold_expires_nothing() {
    let fake = Fake::default();
    let (a, owner_a) = owner(&fake, 1);
    let (b, owner_b) = owner(&fake, 2);
    let held = created(&a, &owner_a).await.hold;
    wrote(&a, held, &offsets_at(3)).await;
    let read = a.offsets(held.num, None).await.unwrap();
    b.load(NAME, &owner_b).await.unwrap().unwrap();
    assert_eq!(a.expire(held, &read).await.unwrap(), Wrote::Fenced);
    assert_eq!(b.offsets(held.num, None).await.unwrap().len(), 3);
}

#[tokio::test(start_paused = true)]
async fn an_expire_of_nothing_writes_nothing() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let held = created(&table, &owner).await.hold;
    let sent = fake.submits().len();
    let none: [StoredOffset; 0] = [];
    assert_eq!(table.expire(held, &none).await.unwrap(), Wrote::Committed);
    assert_eq!(fake.submits().len(), sent);
}

#[tokio::test(start_paused = true)]
async fn a_list_returns_the_groups_as_they_were_created_written_and_deleted() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    assert!(table.list().await.unwrap().is_empty());
    let first = table.create("first", &owner).await.unwrap();
    let second = table.create("second", &owner).await.unwrap();
    table
        .write("second", second.hold, &generation(4, members(2, 10)))
        .await
        .unwrap();
    let listed = table.list().await.unwrap();
    let got: Vec<_> = listed.iter().map(|g| (g.num, g.name.as_str())).collect();
    assert_eq!(got, [(GroupNum(1), "first"), (GroupNum(2), "second")]);
    assert_eq!(listed[0].record, first.record);
    assert_eq!(listed[1].record, record(true, 4));
    table
        .write("first", first.hold, &Write::DeleteGroup)
        .await
        .unwrap();
    let listed = table.list().await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].name, "second");
}

#[tokio::test(start_paused = true)]
async fn a_deleted_groups_members_and_offsets_are_gone_after_a_clear_and_a_new_group_of_its_name_is_not_touched()
 {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    let old = created(&table, &owner).await.hold;
    wrote(&table, old, &generation(1, members(3, 10))).await;
    wrote(&table, old, &offsets_at(250)).await;
    assert_eq!(
        wrote(&table, old, &Write::DeleteGroup).await,
        Wrote::Committed
    );
    let kv = fake.kv(RETRY_FOR, counting());
    assert_eq!(keys_under(&kv, "go/1/").await.len(), 250);
    let new = created(&table, &owner).await.hold;
    assert_eq!(new.num, GroupNum(2));
    wrote(&table, new, &generation(1, members(2, 10))).await;
    wrote(&table, new, &offsets_at(5)).await;
    let sent = fake.submits().len();
    table.clear_deleted(|_| true).await.unwrap();
    for prefix in ["gm/1/", "go/1/", "gd/"] {
        assert_eq!(
            keys_under(&kv, prefix).await,
            Vec::<String>::new(),
            "{prefix}"
        );
    }
    assert_eq!(keys_under(&kv, "go/2/").await.len(), 5);
    assert_eq!(keys_under(&kv, "gm/2/").await.len(), 2);
    for page in ops_of(&fake, sent) {
        assert!(page.len() <= 100, "{} operations", page.len());
    }
    table.clear_deleted(|_| true).await.unwrap();
    assert_eq!(keys_under(&kv, "go/2/").await.len(), 5);
}

#[tokio::test(start_paused = true)]
async fn a_clear_leaves_the_groups_whose_names_it_does_not_own() {
    let fake = Fake::default();
    let (table, owner) = owner(&fake, 1);
    for name in ["mine", "theirs"] {
        let held = table.create(name, &owner).await.unwrap().hold;
        table.write(name, held, &offsets_at(3)).await.unwrap();
        table.write(name, held, &Write::DeleteGroup).await.unwrap();
    }
    table.clear_deleted(|name| name == "mine").await.unwrap();
    let kv = fake.kv(RETRY_FOR, counting());
    assert_eq!(keys_under(&kv, "go/1/").await, Vec::<String>::new());
    assert_eq!(keys_under(&kv, "go/2/").await.len(), 3);
    assert_eq!(keys_under(&kv, "gd/").await, ["gd/2"]);
}
