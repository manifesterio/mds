use crate::common::{EPOCH_MS, Fake, Step, counting, start, start_with};
use mds_kafka_broker_core::configs::{ConfigChange, ConfigError, ConfigOverrides};
use mds_kafka_broker_core::ids::{TopicId, TopicName, TopicNum};
use mds_kafka_broker_core::topic::Topic;
use mds_kafka_broker_storage::catalog::{
    AlterError, Catalog, CreateError, DeleteError, GrowError, NewTopic,
};
use mds_kafka_broker_storage::kv::{Cond, RandomBytes, StoreError, delete, put};
use mds_kafka_broker_storage::values::{DeletedTopicValue, TopicValue, encode_counter};
use prost::Message as _;
use pulicat_proto::v1::{VersionMismatch, abort_reason::Reason};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::time::sleep;

const RETRY_FOR: Duration = Duration::from_secs(3);

fn name(text: &str) -> TopicName {
    TopicName::parse(text).unwrap()
}

fn new_topic(text: &str, partitions: u32) -> NewTopic {
    NewTopic {
        name: name(text),
        partitions,
        replication_factor: 3,
        configs: ConfigOverrides::default(),
    }
}

fn record(topic: &Topic) -> Vec<u8> {
    TopicValue::from_topic(topic).encode_to_vec()
}

fn id_key(topic: &Topic) -> Vec<u8> {
    format!("ti/{}", topic.id).into_bytes()
}

/// A second catalog on `fake`, over a connection of its own, as another broker has.
fn another(fake: &Fake) -> Catalog {
    Catalog::new(fake.kv(RETRY_FOR, counting()))
}

#[track_caller]
fn created(outcome: Result<Topic, CreateError>) -> Topic {
    outcome.unwrap_or_else(|e| panic!("expected a topic, got {e:?}"))
}

/// Creates each of `names` with one partition, in order.
async fn create_all(catalog: &Catalog, names: impl IntoIterator<Item = String>) -> Vec<Topic> {
    let mut topics = Vec::new();
    for text in names {
        let outcome = catalog.create(new_topic(&text, 1), false).await;
        topics.push(outcome.unwrap());
    }
    topics
}

#[tokio::test(start_paused = true)]
async fn a_create_is_one_submit_of_the_counter_and_three_puts_if_absent() {
    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"topics", &encode_counter(16));
    let counter = fake.version(b"topics").unwrap();
    let entries = [("retention.ms".to_owned(), "86400000".to_owned())];
    let new = NewTopic {
        configs: ConfigOverrides::from_entries(entries).unwrap(),
        ..new_topic("orders", 12)
    };
    let topic = created(Catalog::new(kv).create(new.clone(), false).await);
    let expected = Topic {
        num: TopicNum(17),
        name: new.name,
        id: topic.id,
        partitions: 12,
        replication_factor: 3,
        configs: new.configs,
        created_ms: EPOCH_MS,
    };
    assert_eq!(topic, expected);
    assert_ne!(topic.id, TopicId([0; 16]), "a topic id is never zero");
    assert_eq!(
        fake.submits(),
        [vec![
            put(
                b"topics".to_vec(),
                encode_counter(17),
                Cond::Version(counter)
            ),
            put(b"tn/orders".to_vec(), b"17".to_vec(), Cond::Absent),
            put(id_key(&topic), b"17".to_vec(), Cond::Absent),
            put(b"t/17".to_vec(), record(&topic), Cond::Absent),
        ]]
    );
}

#[tokio::test(start_paused = true)]
async fn the_first_topic_is_number_1_and_puts_the_counter_if_absent() {
    let (fake, kv) = start(RETRY_FOR);
    let topic = created(Catalog::new(kv).create(new_topic("a", 1), false).await);
    assert_eq!(topic.num, TopicNum(1));
    assert_eq!(
        fake.submits()[0][0],
        put(b"topics".to_vec(), encode_counter(1), Cond::Absent)
    );
}

#[tokio::test(start_paused = true)]
async fn an_existing_name_answers_already_exists_and_changes_nothing() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    created(catalog.create(new_topic("orders", 1), false).await);
    let counter = fake.version(b"topics");
    let outcome = catalog.create(new_topic("orders", 5), false).await;
    let Err(CreateError::AlreadyExists) = outcome else {
        panic!("expected AlreadyExists, got {outcome:?}");
    };
    assert_eq!(fake.version(b"topics"), counter);
    assert_eq!(fake.submits().len(), 2, "one Submit each");
}

/// Creates `first` and `second` from two catalogs whose reads both answer before either
/// Submits.
async fn race(first: &str, second: &str) -> (Fake, Vec<Result<Topic, CreateError>>) {
    let (fake, kv) = start(RETRY_FOR);
    fake.lag(Duration::from_millis(100));
    let tasks = [(Catalog::new(kv), first), (another(&fake), second)].map(|(catalog, text)| {
        let new = new_topic(text, 1);
        tokio::spawn(async move { catalog.create(new, false).await })
    });
    let mut outcomes = Vec::new();
    for task in tasks {
        outcomes.push(task.await.unwrap());
    }
    (fake, outcomes)
}

#[tokio::test(start_paused = true)]
async fn two_creates_racing_for_one_name_end_with_one_topic() {
    let (fake, outcomes) = race("orders", "orders").await;
    let won = outcomes.iter().filter(|o| o.is_ok()).count();
    let lost = outcomes
        .iter()
        .filter(|o| matches!(o, Err(CreateError::AlreadyExists)))
        .count();
    assert_eq!((won, lost), (1, 1), "outcomes: {outcomes:?}");
    assert_eq!(fake.value(b"topics"), Some(encode_counter(1)));
    assert_eq!(
        fake.submits().len(),
        3,
        "the winner's, the loser's on the moved counter, and the loser's again"
    );
}

#[tokio::test(start_paused = true)]
async fn two_creates_racing_for_the_counter_both_commit_with_different_numbers() {
    let (fake, outcomes) = race("a", "b").await;
    let mut nums: Vec<u64> = outcomes.into_iter().map(|o| created(o).num.0).collect();
    nums.sort_unstable();
    assert_eq!(nums, [1, 2]);
    assert_eq!(fake.value(b"topics"), Some(encode_counter(2)));
    assert!(fake.value(b"tn/a").is_some() && fake.value(b"tn/b").is_some());
}

#[tokio::test(start_paused = true)]
async fn a_create_whose_answer_was_lost_commits_once_and_answers_the_topic() {
    let (fake, kv) = start(RETRY_FOR);
    fake.script([Step::Pass, Step::Lose]);
    let topic = created(Catalog::new(kv).create(new_topic("orders", 1), false).await);
    assert_eq!(topic.num, TopicNum(1));
    let ids = fake.txn_ids();
    assert_eq!((ids.len(), &ids[0]), (2, &ids[1]), "one Submit, sent twice");
    assert_eq!(fake.value(b"tn/orders"), Some(b"1".to_vec()));
}

#[tokio::test(start_paused = true)]
async fn a_create_applied_whose_answer_was_lost_and_forgotten_is_unknown() {
    let (fake, kv) = start(RETRY_FOR);
    fake.script([Step::Pass, Step::Forget]);
    let outcome = Catalog::new(kv).create(new_topic("orders", 1), false).await;
    let Err(CreateError::Store(StoreError::OutcomeUnknown)) = outcome else {
        panic!("expected OutcomeUnknown, got {outcome:?}");
    };
    assert_eq!(fake.value(b"tn/orders"), Some(b"1".to_vec()));
    assert_eq!(fake.value(b"topics"), Some(encode_counter(1)));
}

#[tokio::test(start_paused = true)]
async fn a_zero_topic_id_is_never_given_out() {
    let calls = Arc::new(AtomicUsize::new(0));
    let random = RandomBytes::from_fn(move |bytes| {
        if calls.fetch_add(1, Ordering::SeqCst) == 0 {
            bytes.fill(0);
        } else {
            counting().fill(bytes);
        }
    });
    let (_fake, kv) = start_with(RETRY_FOR, random);
    let topic = created(Catalog::new(kv).create(new_topic("a", 1), false).await);
    assert_ne!(topic.id, TopicId([0; 16]));
}

#[tokio::test(start_paused = true)]
async fn validate_only_checks_the_name_and_writes_nothing() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    let would = created(catalog.create(new_topic("orders", 4), true).await);
    assert_eq!((would.num, would.partitions), (TopicNum(0), 4));
    assert_ne!(would.id, TopicId([0; 16]));
    assert!(fake.submits().is_empty(), "no Submit");
    created(catalog.create(new_topic("orders", 4), false).await);
    let outcome = catalog.create(new_topic("orders", 4), true).await;
    let Err(CreateError::AlreadyExists) = outcome else {
        panic!("expected AlreadyExists, got {outcome:?}");
    };
    assert_eq!(fake.submits().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_record_past_64_kib_is_refused_before_any_submit() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    let replicas: Vec<String> = (0..10_000).map(|p| format!("{p}:1")).collect();
    let entry = (
        "leader.replication.throttled.replicas".to_owned(),
        replicas.join(","),
    );
    let new = NewTopic {
        configs: ConfigOverrides::from_entries([entry]).unwrap(),
        ..new_topic("big", 1)
    };
    for validate_only in [true, false] {
        let outcome = catalog.create(new.clone(), validate_only).await;
        let Err(CreateError::TooLarge) = outcome else {
            panic!("expected TooLarge with validate_only {validate_only}, got {outcome:?}");
        };
    }
    assert!(fake.submits().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_recreated_topic_gets_a_new_number_and_id_and_no_number_is_reused() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    let first = created(catalog.create(new_topic("orders", 1), false).await);
    catalog.delete(first.num).await.unwrap();
    let again = created(catalog.create(new_topic("orders", 1), false).await);
    assert_eq!((first.num, again.num), (TopicNum(1), TopicNum(2)));
    assert_ne!(first.id, again.id);
    let other = created(catalog.create(new_topic("other", 1), false).await);
    assert_eq!(other.num, TopicNum(3));
    assert!(fake.value(b"td/1").is_some(), "the deleted record stays");
    assert_eq!(catalog.by_id(first.id).await.unwrap(), None);
    assert_eq!(catalog.by_name(&name("orders")).await.unwrap(), Some(again));
}

#[tokio::test(start_paused = true)]
async fn a_delete_is_one_submit_of_three_checked_deletes_and_the_deleted_record() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    let topic = created(catalog.create(new_topic("orders", 2), false).await);
    let keys = [b"tn/orders".to_vec(), id_key(&topic), b"t/1".to_vec()];
    let held = keys.clone().map(|key| fake.version(&key).unwrap());
    tokio::time::advance(Duration::from_secs(5)).await;
    catalog.delete(topic.num).await.unwrap();
    let gone = DeletedTopicValue {
        topic: Some(TopicValue::from_topic(&topic)),
        deleted_ms: EPOCH_MS + 5_000,
    };
    let [name_key, id_key, record_key] = keys;
    assert_eq!(
        fake.submits().last(),
        Some(&vec![
            delete(name_key.clone(), Cond::Version(held[0])),
            delete(id_key.clone(), Cond::Version(held[1])),
            delete(record_key.clone(), Cond::Version(held[2])),
            put(b"td/1".to_vec(), gone.encode_to_vec(), Cond::Absent),
        ])
    );
    for key in [name_key, id_key, record_key] {
        assert_eq!(fake.value(&key), None);
    }
    let outcome = catalog.delete(topic.num).await;
    let Err(DeleteError::NotFound) = outcome else {
        panic!("a second delete must answer NotFound, got {outcome:?}");
    };
}

#[tokio::test(start_paused = true)]
async fn a_delete_whose_answer_was_lost_commits_once() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    let topic = created(catalog.create(new_topic("orders", 1), false).await);
    fake.script([Step::Pass, Step::Pass, Step::Lose]);
    catalog.delete(topic.num).await.unwrap();
    let ids = fake.txn_ids();
    assert_eq!((ids.len(), &ids[1]), (3, &ids[2]), "one Submit, sent twice");
    assert_eq!(fake.value(b"t/1"), None);
    assert!(fake.value(b"td/1").is_some());
}

#[tokio::test(start_paused = true)]
async fn a_delete_applied_whose_answer_was_lost_and_forgotten_is_unknown() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    let topic = created(catalog.create(new_topic("orders", 1), false).await);
    fake.script([Step::Pass, Step::Pass, Step::Forget]);
    let outcome = catalog.delete(topic.num).await;
    let Err(DeleteError::Store(StoreError::OutcomeUnknown)) = outcome else {
        panic!("expected OutcomeUnknown, got {outcome:?}");
    };
    assert_eq!(fake.value(b"t/1"), None);
    assert!(fake.value(b"td/1").is_some());
}

#[tokio::test(start_paused = true)]
async fn a_delete_that_races_a_grow_reads_again_and_deletes_the_grown_record() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    let topic = created(catalog.create(new_topic("orders", 1), false).await);
    fake.lag(Duration::from_millis(100));
    let grower = another(&fake);
    let grow = tokio::spawn(async move { grower.grow(&name("orders"), 4, false).await });
    sleep(Duration::from_millis(50)).await;
    catalog.delete(topic.num).await.unwrap();
    let grown = grow.await.unwrap().unwrap();
    assert_eq!(grown.partitions, 4);
    assert_eq!(
        fake.submits().len(),
        4,
        "the create, the grow, the delete on the old version, and the delete again"
    );
    let gone = DeletedTopicValue::decode(fake.value(b"td/1").unwrap().as_slice()).unwrap();
    assert_eq!(gone.topic.map(|t| t.partitions), Some(4));
}

#[tokio::test(start_paused = true)]
async fn a_grow_is_one_version_checked_put_and_counts_only_grow() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    created(catalog.create(new_topic("orders", 3), false).await);
    let held = fake.version(b"t/1").unwrap();
    let grown = catalog.grow(&name("orders"), 5, false).await.unwrap();
    assert_eq!(grown.partitions, 5);
    assert_eq!(
        fake.submits().last(),
        Some(&vec![put(
            b"t/1".to_vec(),
            record(&grown),
            Cond::Version(held)
        )])
    );
    for count in [5, 2, 0] {
        let outcome = catalog.grow(&name("orders"), count, false).await;
        let Err(GrowError::NotAGrowth { current: 5 }) = outcome else {
            panic!("expected NotAGrowth from 5 to {count}, got {outcome:?}");
        };
    }
    let would = catalog.grow(&name("orders"), 9, true).await.unwrap();
    assert_eq!(would.partitions, 9);
    assert_eq!(
        fake.submits().len(),
        2,
        "no Submit but the create and the grow"
    );
    assert_eq!(fake.value(b"t/1"), Some(record(&grown)));
    let outcome = catalog.grow(&name("nothing"), 2, false).await;
    let Err(GrowError::NotFound) = outcome else {
        panic!("expected NotFound, got {outcome:?}");
    };
}

#[tokio::test(start_paused = true)]
async fn a_grow_whose_answer_was_lost_commits_once() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    created(catalog.create(new_topic("orders", 1), false).await);
    fake.script([Step::Pass, Step::Pass, Step::Lose]);
    let grown = catalog.grow(&name("orders"), 2, false).await.unwrap();
    assert_eq!(grown.partitions, 2);
    let ids = fake.txn_ids();
    assert_eq!((ids.len(), &ids[1]), (3, &ids[2]), "one Submit, sent twice");
}

#[tokio::test(start_paused = true)]
async fn a_grow_applied_whose_answer_was_lost_and_forgotten_is_unknown() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    created(catalog.create(new_topic("orders", 1), false).await);
    fake.script([Step::Pass, Step::Pass, Step::Forget]);
    let outcome = catalog.grow(&name("orders"), 3, false).await;
    let Err(GrowError::Store(StoreError::OutcomeUnknown)) = outcome else {
        panic!("expected OutcomeUnknown, got {outcome:?}");
    };
    let topic = catalog.by_name(&name("orders")).await.unwrap().unwrap();
    assert_eq!(topic.partitions, 3);
}

#[tokio::test(start_paused = true)]
async fn a_grow_whose_record_moved_reads_again() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    created(catalog.create(new_topic("orders", 1), false).await);
    let actual = fake.version(b"t/1");
    fake.abort_next(0, Reason::VersionMismatch(VersionMismatch { actual }));
    let grown = catalog.grow(&name("orders"), 3, false).await.unwrap();
    assert_eq!(grown.partitions, 3);
    assert_eq!(
        fake.submits().len(),
        3,
        "the create, the aborted grow, the grow"
    );
}

#[tokio::test(start_paused = true)]
async fn lookups_by_name_read_past_100_keys_in_the_order_asked() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    create_all(&catalog, (0..150).map(|n| format!("t{n}"))).await;
    let mut asked: Vec<TopicName> = (0..150).rev().map(|n| name(&format!("t{n}"))).collect();
    asked.insert(70, name("missing"));
    let before = fake.transact_reads().len();
    let found = catalog.by_names(&asked).await.unwrap();
    let sizes: Vec<usize> = fake.transact_reads()[before..]
        .iter()
        .map(Vec::len)
        .collect();
    assert_eq!(
        sizes,
        [100, 51, 100, 50],
        "the names, then the records, in batches"
    );
    let seen: Vec<Option<&TopicName>> = found.iter().map(|t| t.as_ref().map(|t| &t.name)).collect();
    let expected: Vec<Option<&TopicName>> = asked
        .iter()
        .map(|n| (n.as_str() != "missing").then_some(n))
        .collect();
    assert_eq!(seen, expected);
}

#[tokio::test(start_paused = true)]
async fn lookups_by_id_answer_in_the_order_asked_with_none_for_an_id_that_does_not_exist() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    let topics = create_all(&catalog, ["a".to_owned(), "b".to_owned()]).await;
    let asked = [topics[1].id, TopicId([9; 16]), topics[0].id];
    let before = fake.transact_reads().len();
    let found = catalog.by_ids(&asked).await.unwrap();
    assert_eq!(
        found,
        [Some(topics[1].clone()), None, Some(topics[0].clone())]
    );
    assert_eq!(
        fake.transact_reads().len() - before,
        2,
        "the ids, then the records"
    );
}

#[tokio::test(start_paused = true)]
async fn a_name_whose_record_is_gone_is_absent_but_a_record_of_another_topic_is_corrupt() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    let topics = create_all(&catalog, ["a".to_owned(), "b".to_owned()]).await;
    assert_eq!(
        catalog.by_id(topics[0].id).await.unwrap().as_ref(),
        Some(&topics[0])
    );
    assert_eq!(catalog.by_id(TopicId([9; 16])).await.unwrap(), None);
    fake.delete(b"t/1");
    assert_eq!(catalog.by_name(&name("a")).await.unwrap(), None);
    assert_eq!(catalog.by_id(topics[0].id).await.unwrap(), None);
    fake.put(b"tn/a", b"2");
    let outcome = catalog.by_name(&name("a")).await;
    let Err(StoreError::Corrupt { .. }) = outcome else {
        panic!("a name key that points at another topic is corrupt, got {outcome:?}");
    };
    fake.put(&id_key(&topics[0]), b"2");
    let outcome = catalog.by_id(topics[0].id).await;
    let Err(StoreError::Corrupt { .. }) = outcome else {
        panic!("an id key that points at another topic is corrupt, got {outcome:?}");
    };
}

#[tokio::test(start_paused = true)]
async fn every_topic_is_listed_by_number() {
    let (_fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    let topics = create_all(&catalog, (1..=12).map(|n| format!("t{n}"))).await;
    catalog.delete(topics[4].num).await.unwrap();
    let nums: Vec<u64> = catalog
        .all()
        .await
        .unwrap()
        .iter()
        .map(|t| t.num.0)
        .collect();
    assert_eq!(nums, [1, 2, 3, 4, 6, 7, 8, 9, 10, 11, 12]);
}

#[tokio::test(start_paused = true)]
async fn a_change_through_one_catalog_is_seen_at_once_through_another() {
    let (fake, kv) = start(RETRY_FOR);
    let (one, other) = (Catalog::new(kv), another(&fake));
    let topic = created(one.create(new_topic("orders", 1), false).await);
    assert_eq!(
        other.by_name(&name("orders")).await.unwrap(),
        Some(topic.clone())
    );
    other.grow(&name("orders"), 6, false).await.unwrap();
    let seen = one.by_name(&name("orders")).await.unwrap();
    assert_eq!(seen.map(|t| t.partitions), Some(6));
    let change = setting(&[("retention.ms", "1000")]);
    other
        .alter_configs(&name("orders"), change, false)
        .await
        .unwrap();
    let seen = one.by_name(&name("orders")).await.unwrap();
    assert_eq!(seen.unwrap().configs.get("retention.ms"), Some("1000"));
    other.delete(topic.num).await.unwrap();
    assert_eq!(one.by_name(&name("orders")).await.unwrap(), None);
    assert_eq!(one.by_id(topic.id).await.unwrap(), None);
    assert_eq!(one.all().await.unwrap(), []);
}

/// A change that sets each `(name, value)` on the overrides it is given.
fn setting(
    pairs: &[(&str, &str)],
) -> impl Fn(&ConfigOverrides) -> Result<ConfigOverrides, ConfigError> + use<> {
    let changes: Vec<(String, ConfigChange)> = pairs
        .iter()
        .map(|(name, value)| ((*name).to_owned(), ConfigChange::Set((*value).to_owned())))
        .collect();
    move |current| current.with_changes(&changes)
}

#[track_caller]
fn altered(outcome: Result<Topic, AlterError>) -> Topic {
    outcome.unwrap_or_else(|e| panic!("expected the altered topic, got {e:?}"))
}

#[tokio::test(start_paused = true)]
async fn an_alter_is_one_version_checked_put_of_the_record() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    let topic = created(catalog.create(new_topic("orders", 3), false).await);
    let held = fake.version(b"t/1").unwrap();
    let change = setting(&[("retention.ms", "1000")]);
    let after = altered(catalog.alter_configs(&name("orders"), change, false).await);
    let expected = Topic {
        configs: ConfigOverrides::from_entries([("retention.ms".to_owned(), "1000".to_owned())])
            .unwrap(),
        ..topic
    };
    assert_eq!(after, expected);
    assert_eq!(
        fake.submits().last(),
        Some(&vec![put(
            b"t/1".to_vec(),
            record(&after),
            Cond::Version(held)
        )])
    );
    assert_eq!(fake.value(b"t/1"), Some(record(&after)));
}

#[tokio::test(start_paused = true)]
async fn validate_only_checks_an_alter_and_makes_no_submit() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    created(catalog.create(new_topic("orders", 1), false).await);
    let before = fake.value(b"t/1");
    let change = setting(&[("segment.ms", "100")]);
    let would = altered(catalog.alter_configs(&name("orders"), change, true).await);
    assert_eq!(would.configs.get("segment.ms"), Some("100"));
    let outcome = catalog
        .alter_configs(&name("orders"), setting(&[("segment.ms", "0")]), true)
        .await;
    let Err(AlterError::Config(ConfigError::InvalidValue { .. })) = outcome else {
        panic!("expected an invalid value, got {outcome:?}");
    };
    assert_eq!(fake.submits().len(), 1, "only the create");
    assert_eq!(fake.value(b"t/1"), before);
}

#[tokio::test(start_paused = true)]
async fn an_alter_of_a_missing_topic_checks_the_change_before_answering_not_found() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    for validate_only in [false, true] {
        let good = setting(&[("retention.ms", "1")]);
        let outcome = catalog
            .alter_configs(&name("nothing"), good, validate_only)
            .await;
        let Err(AlterError::NotFound) = outcome else {
            panic!("expected NotFound, got {outcome:?}");
        };
        let unknown = setting(&[("no.such.config", "1")]);
        let outcome = catalog
            .alter_configs(&name("nothing"), unknown, validate_only)
            .await;
        let Err(AlterError::Config(ConfigError::UnknownName(_))) = outcome else {
            panic!("the unknown name is found first, got {outcome:?}");
        };
    }
    assert!(fake.submits().is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_alter_whose_answer_was_lost_commits_once() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    created(catalog.create(new_topic("orders", 1), false).await);
    fake.script([Step::Pass, Step::Pass, Step::Lose]);
    let change = setting(&[("retention.ms", "1000")]);
    let after = altered(catalog.alter_configs(&name("orders"), change, false).await);
    assert_eq!(after.configs.get("retention.ms"), Some("1000"));
    let ids = fake.txn_ids();
    assert_eq!((ids.len(), &ids[1]), (3, &ids[2]), "one Submit, sent twice");
}

#[tokio::test(start_paused = true)]
async fn an_alter_applied_whose_answer_was_lost_and_forgotten_is_unknown_and_not_applied_again() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    created(catalog.create(new_topic("orders", 1), false).await);
    fake.script([Step::Pass, Step::Pass, Step::Forget]);
    let first = catalog.clone();
    let alter = tokio::spawn(async move {
        let change = setting(&[("retention.ms", "1000")]);
        first.alter_configs(&name("orders"), change, false).await
    });
    // The other client's change lands while the first alter waits to send its Submit again.
    sleep(Duration::from_millis(100)).await;
    let (other, change) = (another(&fake), setting(&[("retention.ms", "2000")]));
    altered(other.alter_configs(&name("orders"), change, false).await);
    let outcome = alter.await.unwrap();
    let Err(AlterError::Store(StoreError::OutcomeUnknown)) = outcome else {
        panic!("expected OutcomeUnknown, got {outcome:?}");
    };
    let topic = catalog.by_name(&name("orders")).await.unwrap().unwrap();
    assert_eq!(topic.configs.get("retention.ms"), Some("2000"));
}

#[tokio::test(start_paused = true)]
async fn an_alter_racing_a_grow_and_another_alter_loses_neither() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    created(catalog.create(new_topic("orders", 1), false).await);
    fake.lag(Duration::from_millis(100));
    let (first, second, grower) = (another(&fake), another(&fake), another(&fake));
    let tasks = (
        tokio::spawn(async move {
            let change = setting(&[("retention.ms", "1000")]);
            first.alter_configs(&name("orders"), change, false).await
        }),
        tokio::spawn(async move {
            let change = setting(&[("segment.ms", "2000")]);
            second.alter_configs(&name("orders"), change, false).await
        }),
        tokio::spawn(async move { grower.grow(&name("orders"), 4, false).await }),
    );
    altered(tasks.0.await.unwrap());
    altered(tasks.1.await.unwrap());
    tasks.2.await.unwrap().unwrap();
    let topic = catalog.by_name(&name("orders")).await.unwrap().unwrap();
    assert_eq!(topic.partitions, 4);
    assert_eq!(
        topic.configs.iter().collect::<Vec<_>>(),
        [("retention.ms", "1000"), ("segment.ms", "2000")]
    );
    assert!(
        fake.submits().len() > 4,
        "some Submits were aborted and made again"
    );
}

#[tokio::test(start_paused = true)]
async fn an_alter_of_a_deleted_topic_answers_not_found() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    let topic = created(catalog.create(new_topic("orders", 1), false).await);
    catalog.delete(topic.num).await.unwrap();
    let outcome = catalog
        .alter_configs(&name("orders"), setting(&[("retention.ms", "1")]), false)
        .await;
    let Err(AlterError::NotFound) = outcome else {
        panic!("expected NotFound, got {outcome:?}");
    };
    let again = created(catalog.create(new_topic("orders", 1), false).await);
    fake.lag(Duration::from_millis(100));
    let deleter = another(&fake);
    let delete = tokio::spawn(async move { deleter.delete(again.num).await });
    sleep(Duration::from_millis(50)).await;
    let outcome = catalog
        .alter_configs(&name("orders"), setting(&[("retention.ms", "1")]), false)
        .await;
    let Err(AlterError::NotFound) = outcome else {
        panic!("an alter whose topic is deleted under it answers NotFound, got {outcome:?}");
    };
    delete.await.unwrap().unwrap();
    let aborted = fake.submits().last().cloned().unwrap();
    assert_eq!(aborted.len(), 1, "the alter's Submit, aborted: {aborted:?}");
}

#[tokio::test(start_paused = true)]
async fn an_alter_past_64_kib_or_on_a_corrupt_record_is_refused_before_any_submit() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    created(catalog.create(new_topic("big", 1), false).await);
    let replicas: Vec<String> = (0..10_000).map(|p| format!("{p}:1")).collect();
    let replicas = replicas.join(",");
    for validate_only in [true, false] {
        let change = setting(&[("leader.replication.throttled.replicas", &replicas)]);
        let outcome = catalog
            .alter_configs(&name("big"), change, validate_only)
            .await;
        let Err(AlterError::TooLarge) = outcome else {
            panic!("expected TooLarge with validate_only {validate_only}, got {outcome:?}");
        };
    }
    fake.put(b"t/1", b"\xff not a record");
    let outcome = catalog
        .alter_configs(&name("big"), setting(&[("retention.ms", "1")]), false)
        .await;
    let Err(AlterError::Store(StoreError::Corrupt { .. })) = outcome else {
        panic!("expected a corrupt record, got {outcome:?}");
    };
    assert_eq!(fake.submits().len(), 1, "only the create");
}

#[tokio::test(start_paused = true)]
async fn the_deleted_topics_are_those_whose_marks_were_put_before_the_time_asked() {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    let topics = create_all(&catalog, (1..=3).map(|n| format!("t{n}"))).await;
    for topic in &topics[..2] {
        catalog.delete(topic.num).await.unwrap();
        tokio::time::advance(Duration::from_secs(5)).await;
    }
    for (before_ms, expected) in [
        (EPOCH_MS, vec![]),
        (EPOCH_MS + 1, vec![TopicNum(1)]),
        (EPOCH_MS + 5_000, vec![TopicNum(1)]),
        (u64::MAX, vec![TopicNum(1), TopicNum(2)]),
    ] {
        let found = catalog.deleted(before_ms).await.unwrap();
        assert_eq!(found, expected, "before {before_ms}");
    }
    fake.put(b"td/2", b"\xff not a record");
    let found = catalog.deleted(u64::MAX).await;
    let Err(StoreError::Corrupt { .. }) = found else {
        panic!("expected a corrupt mark, got {found:?}");
    };
}

/// A fake with topic 1 deleted, `partitions` of its partitions with an end and a start each and
/// one with an entry, and a key of topic 10 and of topic 2.
async fn with_deleted(partitions: u32) -> (Fake, Catalog) {
    let (fake, kv) = start(RETRY_FOR);
    let catalog = Catalog::new(kv);
    let topic = created(catalog.create(new_topic("orders", partitions), false).await);
    for partition in 0..partitions {
        for counter in ["l", "s"] {
            let key = format!("d/1/{partition}/{counter}");
            fake.put(key.as_bytes(), &encode_counter(7));
        }
    }
    for key in [
        &b"d/1/0/l/00000000000000000007"[..],
        b"d/10/0/l",
        b"d/2/0/l",
    ] {
        fake.put(key, b"x");
    }
    catalog.delete(topic.num).await.unwrap();
    (fake, catalog)
}

#[tokio::test(start_paused = true)]
async fn a_deleted_topic_is_cleared_100_keys_at_a_time_and_its_mark_goes_last() {
    let (fake, catalog) = with_deleted(120).await;
    for left in [141, 41, 0] {
        assert!(catalog.clear_deleted(TopicNum(1)).await.unwrap());
        assert_eq!(fake.keys(b"d/1/").len(), left);
        assert!(fake.value(b"td/1").is_some(), "{left} keys left");
    }
    let left = catalog.clear_deleted(TopicNum(1)).await.unwrap();
    assert_eq!((left, fake.value(b"td/1")), (false, None));
    let others = [b"d/10/0/l".to_vec(), b"d/2/0/l".to_vec()];
    assert_eq!(fake.keys(b"d/"), others, "the keys of other topics stay");
}

#[tokio::test(start_paused = true)]
async fn a_clear_that_stopped_between_two_pages_is_finished_by_another_broker() {
    let (fake, catalog) = with_deleted(120).await;
    assert!(catalog.clear_deleted(TopicNum(1)).await.unwrap());
    let next = fake.keys(b"d/1/").swap_remove(0);
    fake.lose_writes_of(Some(&next));
    let stopped = catalog.clear_deleted(TopicNum(1)).await;
    let Err(StoreError::OutcomeUnknown) = stopped else {
        panic!("expected OutcomeUnknown, got {stopped:?}");
    };
    assert_eq!(catalog.deleted(u64::MAX).await.unwrap(), [TopicNum(1)]);
    fake.lose_writes_of(None);
    let other = another(&fake);
    while other.clear_deleted(TopicNum(1)).await.unwrap() {}
    assert_eq!(fake.keys(b"d/1/"), Vec::<Vec<u8>>::new());
    assert_eq!(fake.value(b"td/1"), None);
    // The first broker still thinks the topic is there to clear.
    assert!(!catalog.clear_deleted(TopicNum(1)).await.unwrap());
}

/// A fake where topic 17 of `partitions` partitions is deleted and has no key under `d/17/`
/// any more, with a lane record for each of its partitions and one of topic 170.
async fn with_lanes(partitions: u32) -> (Fake, Catalog) {
    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"topics", &encode_counter(16));
    let catalog = Catalog::new(kv);
    let topic = created(catalog.create(new_topic("orders", partitions), false).await);
    assert_eq!(topic.num, TopicNum(17));
    for partition in 0..partitions {
        fake.put(format!("la/17/{partition}").as_bytes(), b"x");
    }
    fake.put(b"la/170/3", b"x");
    catalog.delete(topic.num).await.unwrap();
    (fake, catalog)
}

#[tokio::test(start_paused = true)]
async fn a_cleared_topic_loses_its_lane_records_with_its_mark_and_another_topic_keeps_its_own() {
    let (fake, catalog) = with_lanes(4).await;
    fake.put(b"d/17/3/l", &encode_counter(7));
    assert!(catalog.clear_deleted(TopicNum(17)).await.unwrap());
    assert_eq!(fake.keys(b"la/17/").len(), 4, "after the data");
    let before = fake.submits().len();
    assert!(!catalog.clear_deleted(TopicNum(17)).await.unwrap());
    assert_eq!(fake.submits().len() - before, 1);
    assert_eq!(fake.keys(b"la/"), [b"la/170/3".to_vec()]);
    assert_eq!(fake.value(b"td/17"), None);
}

#[tokio::test(start_paused = true)]
async fn the_lane_records_of_100_partitions_or_more_go_100_a_submit_before_the_mark() {
    for (partitions, left) in [(99, vec![]), (100, vec![0]), (250, vec![150, 50])] {
        let (fake, catalog) = with_lanes(partitions).await;
        for left in left {
            assert!(catalog.clear_deleted(TopicNum(17)).await.unwrap());
            assert_eq!(fake.keys(b"la/17/").len(), left, "of {partitions}");
            assert!(fake.value(b"td/17").is_some(), "of {partitions}");
        }
        assert!(!catalog.clear_deleted(TopicNum(17)).await.unwrap());
        assert_eq!(fake.keys(b"la/"), [b"la/170/3".to_vec()], "of {partitions}");
        assert_eq!(fake.value(b"td/17"), None, "of {partitions}");
        let most = fake.submits().iter().map(Vec::len).max();
        assert!(
            most <= Some(100),
            "of {partitions}: {most:?} ops in a Submit"
        );
    }
}
