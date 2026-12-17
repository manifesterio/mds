use mds_kafka_broker_core::ids::{InvalidTopicName, TopicName};

#[test]
fn names_kafka_accepts_are_kept() {
    let longest = "x".repeat(249);
    for name in [
        "a",
        "orders",
        "a.b_c-D9",
        "...",
        "__consumer_offsets",
        &longest,
    ] {
        let parsed = TopicName::parse(name).unwrap_or_else(|e| panic!("{name:?}: {e}"));
        assert_eq!(parsed.as_str(), name);
    }
}

#[test]
fn a_name_is_refused_for_the_first_rule_it_breaks_in_kafkas_order() {
    let long = "x".repeat(250);
    let long_and_spaced = format!("{} y", "x".repeat(248));
    let refused = [
        ("", InvalidTopicName::Empty),
        (".", InvalidTopicName::Dots),
        ("..", InvalidTopicName::Dots),
        (&long, InvalidTopicName::TooLong(250)),
        (&long_and_spaced, InvalidTopicName::TooLong(250)),
        ("bad name", InvalidTopicName::BadCharacter(' ')),
        ("a/b", InvalidTopicName::BadCharacter('/')),
        ("é", InvalidTopicName::BadCharacter('é')),
    ];
    for (name, why) in refused {
        assert_eq!(TopicName::parse(name), Err(why), "{name:?}");
    }
}

#[test]
fn the_three_internal_names_are_internal() {
    let internal = |name: &str| TopicName::parse(name).unwrap().is_internal();
    for name in [
        "__consumer_offsets",
        "__transaction_state",
        "__cluster_metadata",
    ] {
        assert!(internal(name), "{name}");
    }
    for name in ["orders", "__consumer_offsets2", "_consumer_offsets"] {
        assert!(!internal(name), "{name}");
    }
}
