//! What a handler is given besides the request body: the state its run shares and the request's
//! context. Of this crate it knows only the writer, the reader, the topics, the groups, TLS and the
//! room it holds.
use crate::gate::{Held, ReadGate};
use crate::groups::Groups;
use crate::reader::Reader;
use crate::tls::Tls;
use crate::topics::ProduceTopics;
use crate::writer::Writer;
use mds_kafka_broker_core::cluster::{Broker, ClientOrigin, Cluster, LiveBrokers, Route};
use mds_kafka_broker_core::ids::NodeId;
use mds_kafka_broker_storage::catalog::Catalog;
use mds_kafka_broker_storage::kv::WallClock;
use mds_kafka_broker_storage::producer_ids::ProducerIds;
use std::sync::{Arc, Mutex, PoisonError};

/// What every connection of one run shares. Each run has its own.
#[derive(Debug)]
pub struct BrokerState {
    catalog: Catalog,
    /// The process's producer ids, which every run of it hands out in turn.
    producer_ids: Arc<ProducerIds>,
    topics: Arc<ProduceTopics>,
    writer: Writer,
    reader: Reader,
    fetch_gate: ReadGate,
    groups: Groups,
    cluster: Cluster,
    /// This run, as it registered.
    this: Broker,
    live: Mutex<Arc<LiveBrokers>>,
    wall: WallClock,
    tls: Option<Tls>,
}

impl BrokerState {
    /// The state of the run `this`, with only itself live.
    #[expect(
        clippy::too_many_arguments,
        reason = "one argument for each thing a run shares"
    )]
    pub(crate) fn new(
        catalog: Catalog,
        producer_ids: Arc<ProducerIds>,
        topics: Arc<ProduceTopics>,
        writer: Writer,
        reader: Reader,
        fetch_gate: ReadGate,
        groups: Groups,
        cluster: Cluster,
        this: Broker,
        wall: WallClock,
        tls: Option<Tls>,
    ) -> Self {
        let state = Self {
            catalog,
            producer_ids,
            topics,
            writer,
            reader,
            fetch_gate,
            groups,
            cluster,
            this,
            live: Mutex::default(),
            wall,
            tls,
        };
        state.set_live(Vec::new());
        state
    }

    /// The broker's wall clock, which stamps the batches of `LogAppendTime` topics.
    pub fn wall(&self) -> &WallClock {
        &self.wall
    }

    /// What the listener accepts TLS with, `None` when it is plaintext.
    pub fn tls(&self) -> Option<&Tls> {
        self.tls.as_ref()
    }

    pub fn node_id(&self) -> NodeId {
        self.this.node_id
    }

    /// This run, as it registered.
    pub fn this(&self) -> &Broker {
        &self.this
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub fn producer_ids(&self) -> &ProducerIds {
        &self.producer_ids
    }

    /// The topics produce requests name, as the run keeps them.
    pub fn topics(&self) -> &ProduceTopics {
        &self.topics
    }

    /// Where produced batches go.
    pub fn writer(&self) -> &Writer {
        &self.writer
    }

    /// Where fetched records are read from.
    pub fn reader(&self) -> &Reader {
        &self.reader
    }

    /// The room the fetched records of answers not yet sent may take.
    pub fn fetch_gate(&self) -> &ReadGate {
        &self.fetch_gate
    }

    /// The consumer groups this broker owns.
    pub fn groups(&self) -> &Groups {
        &self.groups
    }

    pub fn cluster(&self) -> &Cluster {
        &self.cluster
    }

    /// The live brokers as last read, this run always among them. It can be up to a heartbeat
    /// interval old.
    pub fn live(&self) -> Arc<LiveBrokers> {
        Arc::clone(&self.live.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// The broker `client` is told to use, from `live`, the live brokers the answer lists: a
    /// broker of the zone it names, any live broker when it names none, or, when its zone has no
    /// live broker, this broker, with an error logged.
    pub fn broker_for(&self, live: &LiveBrokers, client: &ClientOrigin) -> NodeId {
        match live.route(client, self.node_id()) {
            Some(Route::SameZone(broker) | Route::AnyZone(broker)) => broker.node_id,
            Some(Route::NoBrokerInZone { zone, .. }) => {
                let client_id = client.client_id.as_deref();
                tracing::error!(%zone, client_id, "no live broker in the client's zone");
                self.node_id()
            }
            None => self.node_id(),
        }
    }

    /// Sets the live brokers to `brokers`, with this run's own broker in place of whatever they
    /// hold for its node.
    pub(crate) fn set_live(&self, mut brokers: Vec<Broker>) {
        brokers.retain(|broker| broker.node_id != self.node_id());
        brokers.push(self.this.clone());
        let live = Arc::new(LiveBrokers::new(brokers));
        *self.live.lock().unwrap_or_else(PoisonError::into_inner) = live;
    }
}

/// What a handler knows about the request besides its body.
#[derive(Clone, Debug)]
pub struct RequestContext {
    pub client: ClientOrigin,
    pub api_version: i16,
    pub correlation_id: i32,
    /// The request's room in the read gate, given back once every clone is dropped.
    pub held: Held,
}
