use mds_kafka_broker_core::cluster::{Broker, ClientOrigin, LiveBrokers, Route, client_zone};
use mds_kafka_broker_core::ids::{NodeId, RunId, TopicNum, Zone};
use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv4Addr};

fn broker(node: i32, zone: Option<&str>) -> Broker {
    Broker {
        node_id: NodeId(node),
        run: RunId(100 + u64::from(node.unsigned_abs())),
        host: format!("10.0.0.{node}"),
        port: 9092,
        zone: zone.map(Zone::from),
        heartbeat_ms: 0,
    }
}

/// Live brokers `(node, zone)`.
fn live(brokers: &[(i32, Option<&str>)]) -> LiveBrokers {
    let all = brokers.iter().map(|&(node, zone)| broker(node, zone));
    LiveBrokers::new(all.collect())
}

fn nodes(live: &LiveBrokers) -> Vec<i32> {
    live.iter().map(|b| b.node_id.0).collect()
}

fn client(client_id: Option<&str>) -> ClientOrigin {
    ClientOrigin {
        client_id: client_id.map(str::to_owned),
        address: IpAddr::V4(Ipv4Addr::new(10, 1, 2, 3)),
    }
}

/// The node `route` answers, and which case it is.
#[track_caller]
fn routed(live: &LiveBrokers, client: &ClientOrigin, connected: i32) -> (i32, &'static str) {
    match live.route(client, NodeId(connected)) {
        Some(Route::SameZone(broker)) => (broker.node_id.0, "same zone"),
        Some(Route::AnyZone(broker)) => (broker.node_id.0, "any zone"),
        Some(Route::NoBrokerInZone { connected, .. }) => (connected.node_id.0, "none in zone"),
        None => panic!("expected a route from node {connected}, got none"),
    }
}

fn owners(live: &LiveBrokers, groups: usize) -> Vec<i32> {
    (0..groups)
        .map(|g| live.group_owner(&format!("group-{g}")).unwrap().node_id.0)
        .collect()
}

#[test]
fn the_live_brokers_are_sorted_by_node_and_found_by_it() {
    let live = live(&[(5, None), (3, Some("az1")), (2, None)]);
    assert_eq!(nodes(&live), [2, 3, 5]);
    assert_eq!(live.get(NodeId(3)), Some(&broker(3, Some("az1"))));
    assert!(live.get(NodeId(1)).is_none());
}

#[test]
fn every_order_of_the_same_brokers_names_the_same_owner() {
    let forward = live(&[(0, None), (1, None), (2, None), (3, None)]);
    let backward = live(&[(3, None), (2, None), (1, None), (0, None)]);
    assert_eq!(owners(&forward, 200), owners(&backward, 200));
}

#[test]
fn the_owners_are_pinned_for_every_build() {
    let five = live(&[(0, None), (1, None), (2, None), (3, None), (4, None)]);
    assert_eq!(owners(&five, 10), [4, 2, 2, 3, 1, 0, 2, 4, 2, 0]);
}

#[test]
fn nobody_owns_a_group_when_no_broker_is_alive() {
    assert!(LiveBrokers::default().group_owner("g").is_none());
}

#[test]
fn every_broker_names_the_same_planner_and_topics_and_runs_are_shared_out() {
    let forward = live(&[(0, None), (1, None), (2, None)]);
    let backward = live(&[(2, None), (1, None), (0, None)]);
    assert!(forward.planner().is_some());
    assert_eq!(forward.planner(), backward.planner());
    let node = |owner: Option<&Broker>| owner.unwrap().node_id.0;
    let (mut topics, mut runs) = (BTreeSet::new(), BTreeSet::new());
    for n in 1..=100 {
        let (topic, run) = (TopicNum(n), RunId(n));
        assert_eq!(forward.topic_owner(topic), backward.topic_owner(topic));
        assert_eq!(forward.run_owner(run), backward.run_owner(run));
        topics.insert(node(forward.topic_owner(topic)));
        runs.insert(node(forward.run_owner(run)));
    }
    assert_eq!((topics.len(), runs.len()), (3, 3), "every broker owns some");
    let nobody = LiveBrokers::default();
    assert!(nobody.planner().is_none());
    assert!(nobody.topic_owner(TopicNum(1)).is_none());
    assert!(nobody.run_owner(RunId(1)).is_none());
}

#[test]
fn a_node_joining_takes_only_what_it_wins() {
    let before = owners(&live(&[(0, None), (1, None), (2, None), (3, None)]), 2_000);
    let after = owners(
        &live(&[(0, None), (1, None), (2, None), (3, None), (9, None)]),
        2_000,
    );
    let moved: Vec<(i32, i32)> = before
        .iter()
        .zip(&after)
        .filter(|(b, a)| b != a)
        .map(|(b, a)| (*b, *a))
        .collect();
    assert!(!moved.is_empty(), "the new node won nothing");
    assert!(
        moved.iter().all(|&(_, to)| to == 9),
        "groups moved between old nodes: {moved:?}"
    );
}

#[test]
fn a_node_leaving_moves_only_what_it_owned() {
    let before = owners(&live(&[(0, None), (1, None), (2, None), (3, None)]), 2_000);
    let after = owners(&live(&[(0, None), (1, None), (3, None)]), 2_000);
    for (group, (b, a)) in before.iter().zip(&after).enumerate() {
        if *b == 2 {
            assert_ne!(*a, 2, "group {group} is still owned by the node that left");
        } else {
            assert_eq!(a, b, "group {group} moved though its owner stayed");
        }
    }
}

#[test]
fn groups_spread_roughly_evenly() {
    let five = live(&[(0, None), (1, None), (2, None), (3, None), (4, None)]);
    let mut counts = BTreeMap::new();
    for owner in owners(&five, 10_000) {
        *counts.entry(owner).or_insert(0) += 1;
    }
    assert_eq!(counts.len(), 5, "owners: {counts:?}");
    assert!(
        counts.values().all(|&n| (1_600..=2_400).contains(&n)),
        "10,000 groups over 5 nodes: {counts:?}"
    );
}

#[test]
fn a_client_gets_the_one_broker_of_its_zone() {
    let three = live(&[(0, Some("az1")), (1, Some("az2")), (2, Some("az3"))]);
    let tagged = client(Some("app,mds_az=az1"));
    for connected in 0..3 {
        assert_eq!(routed(&three, &tagged, connected), (0, "same zone"));
    }
}

#[test]
fn several_in_the_zone_give_one_client_the_same_broker_from_every_broker() {
    let zones = [Some("az1"), Some("az2"), Some("az3")];
    let nine: Vec<(i32, Option<&str>)> = (0..9_i32)
        .map(|n| (n, zones[usize::try_from(n).unwrap() % 3]))
        .collect();
    let nine = live(&nine);
    let mut chosen = BTreeMap::new();
    for c in 0..300 {
        let id = format!("app-{c},mds_az=az1");
        let first = routed(&nine, &client(Some(&id)), 0);
        for connected in 1..9 {
            assert_eq!(routed(&nine, &client(Some(&id)), connected), first, "{id}");
        }
        assert_eq!(first.1, "same zone", "{id}");
        *chosen.entry(first.0).or_insert(0) += 1;
    }
    assert_eq!(
        chosen.keys().copied().collect::<Vec<_>>(),
        [0, 3, 6],
        "the az1 brokers chosen for 300 clients: {chosen:?}"
    );
}

#[test]
fn no_live_broker_in_the_zone_answers_the_connected_one() {
    let two = live(&[(0, Some("az1")), (1, Some("az2"))]);
    let Some(Route::NoBrokerInZone { zone, connected }) =
        two.route(&client(Some("mds_az=az9")), NodeId(1))
    else {
        panic!("a client of az9 must get no broker of its zone");
    };
    assert_eq!((zone, connected.node_id), (Zone::from("az9"), NodeId(1)));
}

#[test]
fn no_zone_named_gives_one_live_broker_of_any_zone_from_every_broker() {
    let zones = [Some("az1"), Some("az2"), Some("az3")];
    let nine: Vec<(i32, Option<&str>)> = (0..9_i32)
        .map(|n| (n, zones[usize::try_from(n).unwrap() % 3]))
        .collect();
    let nine = live(&nine);
    let mut chosen = BTreeMap::new();
    for c in 0..300 {
        let tag = if c % 2 == 0 { "" } else { ",mds_az=" };
        let id = format!("app-{c}{tag}");
        let first = routed(&nine, &client(Some(&id)), 0);
        for connected in 1..9 {
            assert_eq!(routed(&nine, &client(Some(&id)), connected), first, "{id}");
        }
        assert_eq!(first.1, "any zone", "{id}");
        *chosen.entry(first.0).or_insert(0) += 1;
    }
    assert_eq!(chosen.len(), 9, "300 clients over 9 brokers: {chosen:?}");
    let without_id = routed(&nine, &client(None), 4);
    assert_eq!(without_id, routed(&nine, &client(None), 8));
}

#[test]
fn no_zone_named_and_no_zones_gives_one_broker_from_every_broker() {
    let three = live(&[(0, None), (1, None), (2, None)]);
    let first = routed(&three, &client(Some("app")), 0);
    assert_eq!(first.1, "any zone");
    for connected in 1..3 {
        assert_eq!(routed(&three, &client(Some("app")), connected), first);
    }
}

#[test]
fn zones_counts_the_zones_of_the_live_brokers() {
    assert_eq!(LiveBrokers::default().zones(), 0);
    assert_eq!(live(&[(0, None), (1, None)]).zones(), 0);
    assert_eq!(
        live(&[(0, Some("az1")), (1, None), (2, Some("az1"))]).zones(),
        1
    );
    let two = live(&[(0, Some("az1")), (1, Some("az2")), (2, Some("az1"))]);
    assert_eq!(two.zones(), 2);
}

#[test]
fn a_tag_finds_its_zone_through_a_broker_without_one() {
    let two = live(&[(0, None), (1, Some("az1"))]);
    assert_eq!(
        routed(&two, &client(Some("mds_az=az1")), 0),
        (1, "same zone")
    );
}

#[test]
fn a_connected_broker_that_is_not_live_has_no_route() {
    let one = live(&[(0, Some("az1"))]);
    assert!(one.route(&client(Some("mds_az=az1")), NodeId(7)).is_none());
}

#[test]
fn the_zone_is_the_mds_az_item_of_the_client_id() {
    let cases = [
        (Some("app,mds_az=use1-az2"), Some("use1-az2")),
        (Some("mds_az=x,app"), Some("x")),
        (Some(" app , mds_az=use1-az1 "), Some("use1-az1")),
        (Some("mds_az="), None),
        (Some("app,mds_az= ,x"), None),
        (Some("app"), None),
        (Some("mds_azure=x"), None),
        (Some(""), None),
        (None, None),
    ];
    for (client_id, zone) in cases {
        assert_eq!(
            client_zone(client_id),
            zone.map(Zone::from),
            "the zone of {client_id:?}"
        );
    }
}
