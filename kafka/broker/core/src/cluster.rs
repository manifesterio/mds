//! Brokers, the live set, and which broker answers a client.
use crate::ids::{NodeId, RunId, Zone};
use std::collections::BTreeSet;
use std::net::IpAddr;
use std::time::Duration;

/// How often a broker writes its heartbeat.
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);

/// A broker whose last heartbeat is this old is dead.
pub const BROKER_DEAD_AFTER: Duration = Duration::from_secs(9);

/// The cluster-wide settings, written once by the first broker to start.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cluster {
    /// 22 characters, chosen when the cluster is first opened.
    pub cluster_id: String,
    pub layout_format: u32,
    /// The partition count of an auto-created topic.
    pub num_partitions: u32,
    /// Whether Metadata may create a topic that does not exist.
    pub auto_create: bool,
    pub created_ms: u64,
}

/// What the first broker to start proposes for [`Cluster`]. Later brokers read what was written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClusterDefaults {
    pub num_partitions: u32,
    pub auto_create: bool,
}

/// One registered broker run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Broker {
    pub node_id: NodeId,
    pub run: RunId,
    pub host: String,
    pub port: u16,
    pub zone: Option<Zone>,
    /// When the broker last wrote its heartbeat, by its own wall clock.
    pub heartbeat_ms: u64,
}

impl Broker {
    /// Whether its heartbeat is [`BROKER_DEAD_AFTER`] old at `now_ms`. A heartbeat from the
    /// future is fresh.
    pub fn is_dead_at(&self, now_ms: u64) -> bool {
        now_ms.saturating_sub(self.heartbeat_ms) >= BROKER_DEAD_AFTER.as_secs() * 1_000
    }
}

/// Who is asking: the client id of the request and the address it connected from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientOrigin {
    pub client_id: Option<String>,
    pub address: IpAddr,
}

/// The zone a client says it is in: an `mds_az=<name>` item in its client id, a comma-separated
/// list of items. This is the one place that says how a client names its zone. `None` when the
/// client gives no zone.
pub fn client_zone(client_id: Option<&str>) -> Option<Zone> {
    let mut items = client_id?.split(',');
    let zone = items
        .find_map(|item| item.trim().strip_prefix("mds_az="))?
        .trim();
    (!zone.is_empty()).then(|| Zone::from(zone))
}

/// Which broker a client is told to use.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route<'a> {
    /// A live broker in the zone the client names.
    SameZone(&'a Broker),
    /// The client names no zone: a live broker of any zone, or of none.
    AnyZone(&'a Broker),
    /// No live broker is in the zone the client names. The caller logs an error and answers the
    /// broker the client is connected to for every partition. A broker of another zone is never
    /// answered.
    NoBrokerInZone { zone: Zone, connected: &'a Broker },
}

/// The brokers that are alive, sorted by node id.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LiveBrokers {
    brokers: Vec<Broker>,
}

impl LiveBrokers {
    /// Keeps the brokers whose heartbeat is younger than [`BROKER_DEAD_AFTER`] at `now_ms`, sorted
    /// by node id. A heartbeat from the future counts as fresh.
    pub fn at(mut brokers: Vec<Broker>, now_ms: u64) -> Self {
        brokers.retain(|broker| !broker.is_dead_at(now_ms));
        brokers.sort_by_key(|broker| broker.node_id);
        Self { brokers }
    }

    pub fn iter(&self) -> impl Iterator<Item = &Broker> {
        self.brokers.iter()
    }

    pub fn get(&self, node: NodeId) -> Option<&Broker> {
        self.brokers.iter().find(|broker| broker.node_id == node)
    }

    /// The broker that owns `group`: the highest rendezvous hash of the group name and the node
    /// ids. Every broker that sees the same live set names the same owner. `None` when no broker
    /// is alive.
    pub fn group_owner(&self, group: &str) -> Option<&Broker> {
        rendezvous(self.brokers.iter(), group.as_bytes())
    }

    /// How many zones the live brokers are in. A broker without a zone is in none.
    pub fn zones(&self) -> usize {
        let zones = self.brokers.iter().filter_map(|b| b.zone.as_ref());
        zones.collect::<BTreeSet<_>>().len()
    }

    /// The broker `client` is told to use for every partition, where `connected` is the broker it
    /// asked.
    ///
    /// The choice is a rendezvous hash of the client id and address: among the live brokers of
    /// the zone the client names ([`client_zone`]), or among all live brokers when it names none.
    /// So one client keeps getting the same broker whichever broker it asks. `None` when
    /// `connected` is not in the live set.
    pub fn route(&self, client: &ClientOrigin, connected: NodeId) -> Option<Route<'_>> {
        let connected = self.get(connected)?;
        let client_id = client.client_id.as_deref();
        let key = format!("{}\0{}", client_id.unwrap_or_default(), client.address);
        let Some(zone) = client_zone(client_id) else {
            return rendezvous(self.brokers.iter(), key.as_bytes()).map(Route::AnyZone);
        };
        let in_zone = self
            .brokers
            .iter()
            .filter(|b| b.zone.as_ref() == Some(&zone));
        Some(match rendezvous(in_zone, key.as_bytes()) {
            Some(broker) => Route::SameZone(broker),
            None => Route::NoBrokerInZone { zone, connected },
        })
    }
}

/// The broker of `candidates` with the highest hash of `key` and its node id.
fn rendezvous<'a>(candidates: impl Iterator<Item = &'a Broker>, key: &[u8]) -> Option<&'a Broker> {
    candidates.max_by_key(|broker| hash(key.iter().copied().chain(broker.node_id.0.to_be_bytes())))
}

/// A 64-bit hash that is the same in every build and every version: FNV-1a over the bytes, then
/// the 64-bit finalizer of MurmurHash3, so that inputs that differ in one byte spread well.
fn hash(bytes: impl IntoIterator<Item = u8>) -> u64 {
    let fnv = bytes
        .into_iter()
        .fold(0xcbf2_9ce4_8422_2325, |h: u64, byte| {
            (h ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        });
    let mixed = (fnv ^ (fnv >> 33)).wrapping_mul(0xff51_afd7_ed55_8ccd);
    let mixed = (mixed ^ (mixed >> 33)).wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    mixed ^ (mixed >> 33)
}

#[cfg(test)]
mod tests {
    use super::hash;

    #[test]
    fn the_hash_is_pinned() {
        let key =
            |text: &str, node: i32| text.bytes().chain(node.to_be_bytes()).collect::<Vec<_>>();
        assert_eq!(hash([]), 0xefd0_1f60_ba99_2926);
        assert_eq!(hash(*b"orders"), 0x3252_0fbd_b4da_d5b9);
        assert_eq!(hash(key("group-1", 3)), 0x1f31_f955_09fe_2ee3);
        assert_eq!(hash(key("g", -1)), 0xdbc7_34de_830f_28df);
    }
}
