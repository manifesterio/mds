//! The `groups` table: each group's record, its fence, its members and its committed offsets, and
//! the transactions that change them. Only the broker that owns a group writes it.
use crate::kv::{Kv, StoreError};
use mds_kafka_broker_core::cluster::Broker;
use mds_kafka_broker_core::group::{CommittedOffset, GroupRecord, MemberRecord, Write};
use mds_kafka_broker_core::ids::{GroupNum, TopicPartition};
use pulicat_proto::v1::Version;

/// The version of a group's fence as this owner wrote it. Every write of the group checks it first,
/// so a broker that was replaced as the owner writes nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fence(Version);

/// What an owner holds of a group that has been written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hold {
    pub num: GroupNum,
    pub fence: Fence,
}

/// A group as an owner finds it when it takes the group over.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Loaded {
    pub hold: Hold,
    pub record: GroupRecord,
    pub members: Vec<MemberRecord>,
}

/// A stored offset with the version it was read at.
#[derive(Clone, Debug, PartialEq)]
pub struct StoredOffset {
    pub at: TopicPartition,
    pub offset: CommittedOffset,
    pub version: Version,
}

/// A group as a listing finds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listed {
    pub num: GroupNum,
    pub name: String,
    pub record: GroupRecord,
}

/// How a write of a group ended, when pulicat answered it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wrote {
    Committed,
    /// Another broker has loaded the group since this one did, so nothing was written.
    Fenced,
}

/// Why a write of a group did not end.
#[derive(Debug)]
pub enum WriteError {
    /// A value is larger than pulicat takes, so nothing was written.
    TooLarge,
    Store(StoreError),
}

/// The `groups` table of one cluster.
#[derive(Clone, Debug)]
pub struct GroupTable {
    kv: Kv,
}

impl GroupTable {
    pub fn new(kv: Kv) -> Self {
        Self { kv }
    }

    /// Reads the group named `name` and makes `owner` its owner: the record and the fence in one
    /// read, the members of its generation, then the fence written over the one read. `None` when
    /// the name has no group.
    pub async fn load(&self, name: &str, owner: &Broker) -> Result<Option<Loaded>, StoreError> {
        todo!()
    }

    /// Gives `name` the next group number, with an Empty record at generation 0 and `owner`'s fence.
    /// If the name got a number meanwhile, loads that group.
    pub async fn create(&self, name: &str, owner: &Broker) -> Result<Loaded, StoreError> {
        todo!()
    }

    /// Makes one write of the group `name`. Every transaction starts with the check of the fence
    /// and holds at most 99 operations and about 300 KiB; a larger write takes several.
    pub async fn write(&self, name: &str, hold: Hold, write: &Write) -> Result<Wrote, WriteError> {
        todo!()
    }

    /// The group's offsets for the partitions asked, or all of them, at pulicat's newest state.
    pub async fn offsets(
        &self,
        num: GroupNum,
        asked: Option<&[TopicPartition]>,
    ) -> Result<Vec<StoredOffset>, StoreError> {
        todo!()
    }

    /// Deletes these offsets, each only if it is still at the version read.
    pub async fn expire(&self, hold: Hold, offsets: &[StoredOffset]) -> Result<Wrote, StoreError> {
        todo!()
    }

    /// Every group's record, as a replica holds them now (it may be behind).
    pub async fn list(&self) -> Result<Vec<Listed>, StoreError> {
        todo!()
    }

    /// Clears what is left of deleted groups whose name `owns` accepts: members, offsets, then the
    /// mark.
    pub async fn clear_deleted(&self, owns: impl Fn(&str) -> bool) -> Result<(), StoreError> {
        todo!()
    }
}
