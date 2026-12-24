//! The `groups` table: each group's record, its fence, its members and its committed offsets, and
//! the transactions that change them. Only the broker that owns a group writes it.
use crate::keys;
use crate::kv::Consistency::{Linearizable, Stale};
use crate::kv::{Cond, Entry, Kv, StoreError, Submitted, check, corrupt, delete, put};
use crate::values::{
    DeletedGroupValue, GroupFenceValue, GroupMemberValue, GroupValue, OffsetValue, decode_counter,
    encode_counter,
};
use mds_kafka_broker_core::cluster::Broker;
use mds_kafka_broker_core::group::{CommittedOffset, GroupRecord, MemberRecord, Write};
use mds_kafka_broker_core::ids::{GroupNum, TopicPartition};
use prost::Message as _;
use pulicat_proto::v1::{Op, Version};
use std::collections::{BTreeMap, BTreeSet};

/// The most operations of one transaction of a group, its check of the fence included.
const MAX_OPS: usize = 99;

/// The most bytes of keys and values of one transaction of a group.
const MAX_BYTES: usize = 300 * 1024;

/// The largest value pulicat stores.
const MAX_VALUE: usize = 64 * 1024;

/// The most keys one transactional read takes.
const READ_BATCH: usize = 100;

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

impl From<StoreError> for WriteError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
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

    /// Makes `owner` the owner of the group named `name`, then reads it: the fence is written
    /// first, so no write of an earlier owner can land after the read. Member keys that are not of
    /// the visible generation are deleted. `None` when the name has no group.
    pub async fn load(&self, name: &str, owner: &Broker) -> Result<Option<Loaded>, StoreError> {
        let name_key = keys::group_name(name);
        let Some(named) = self.kv.get(&name_key, Linearizable).await? else {
            return Ok(None);
        };
        let num = std::str::from_utf8(&named.value)
            .ok()
            .and_then(|text| text.parse().ok())
            .map(GroupNum)
            .ok_or_else(|| corrupt(&name_key, "not a group number"))?;
        let fence_key = keys::group_fence(num);
        loop {
            let Some(fence) = self.kv.get(&fence_key, Linearizable).await? else {
                // A group's name and fence are made in one transaction and deleted in one.
                return match self.kv.get(&name_key, Linearizable).await? {
                    None => Ok(None),
                    Some(_) => Err(corrupt(&fence_key, "the group's name has no fence")),
                };
            };
            let value = self.fence_value(owner);
            let taken = put(fence_key.clone(), value, Cond::Version(fence.version));
            let outcome = self.kv.submit_until_answered(vec![taken]).await?.outcome;
            // An abort means another broker wrote the fence since it was read.
            let Submitted::Committed { version, .. } = outcome else {
                continue;
            };
            let hold = Hold {
                num,
                fence: Fence(version),
            };
            let group_key = keys::group(num);
            let Some(group) = self.kv.get(&group_key, Linearizable).await? else {
                return Err(corrupt(&group_key, "the name has no record"));
            };
            let record = GroupValue::decode(group.value.as_slice())
                .map_err(|e| corrupt(&group_key, e))?
                .into_record();
            let (mut members, mut leftovers) = (Vec::new(), Vec::new());
            let prefix = keys::group_members(num);
            for entry in self.kv.scan_all(&prefix, Linearizable).await? {
                let (generation, id) = keys::group_member_at(&entry.key)
                    .ok_or_else(|| corrupt(&entry.key, "not a member key"))?;
                if record.stable && generation == record.generation {
                    let value = GroupMemberValue::decode(entry.value.as_slice())
                        .map_err(|e| corrupt(&entry.key, e))?;
                    members.push(value.into_member(id));
                } else {
                    leftovers.push(delete(entry.key, Cond::Unconditional));
                }
            }
            if leftovers.is_empty() || self.commit(hold, leftovers).await? == Wrote::Committed {
                return Ok(Some(Loaded {
                    hold,
                    record,
                    members,
                }));
            }
        }
    }

    /// Gives `name` the next group number, with an Empty record at generation 0 and `owner`'s fence.
    /// If the name got a number meanwhile, loads that group.
    pub async fn create(&self, name: &str, owner: &Broker) -> Result<Loaded, StoreError> {
        loop {
            let counter = keys::groups();
            let read = self.kv.get(&counter, Linearizable).await?;
            let last = read.as_ref().map(|e| decode_counter(&e.value)).transpose();
            let num = GroupNum(last.map_err(|e| corrupt(&counter, e))?.unwrap_or(0) + 1);
            let record = GroupRecord {
                stable: false,
                generation: 0,
                protocol_type: String::new(),
                protocol: String::new(),
                leader: String::new(),
                state_ms: self.kv.now_ms(),
            };
            let counter_at = read.map_or(Cond::Absent, |e| Cond::Version(e.version));
            let ops = vec![
                put(counter, encode_counter(num.0), counter_at),
                put(
                    keys::group_name(name),
                    num.0.to_string().into_bytes(),
                    Cond::Absent,
                ),
                put(
                    keys::group(num),
                    GroupValue::from_record(name, &record).encode_to_vec(),
                    Cond::Absent,
                ),
                put(
                    keys::group_fence(num),
                    self.fence_value(owner),
                    Cond::Absent,
                ),
            ];
            match self.kv.submit_until_answered(ops).await?.outcome {
                Submitted::Committed { version, .. } => {
                    let hold = Hold {
                        num,
                        fence: Fence(version),
                    };
                    return Ok(Loaded {
                        hold,
                        record,
                        members: Vec::new(),
                    });
                }
                Submitted::Aborted { failed_op: 0, .. } => {}
                Submitted::Aborted { .. } => {
                    if let Some(loaded) = self.load(name, owner).await? {
                        return Ok(loaded);
                    }
                }
            }
        }
    }

    /// Makes one write of the group `name`. Every transaction starts with the check of the fence
    /// and holds at most 99 operations and about 300 KiB; a larger write takes several.
    pub async fn write(&self, name: &str, hold: Hold, write: &Write) -> Result<Wrote, WriteError> {
        let num = hold.num;
        let ops = match write {
            Write::Generation { record, members } => {
                let mut ops = Vec::new();
                for member in members {
                    let key = keys::group_member(num, record.generation, &member.id);
                    ops.push(sized_put(key, &GroupMemberValue::from_member(member))?);
                }
                ops.push(record_put(name, num, record)?);
                ops.extend(self.member_deletes(num, Some(record.generation)).await?);
                ops
            }
            Write::Empty { record } => {
                let mut ops = vec![record_put(name, num, record)?];
                ops.extend(self.member_deletes(num, None).await?);
                ops
            }
            Write::Replaced { record, old, new } => {
                let mut ops = vec![record_put(name, num, record)?];
                for id in old {
                    let key = keys::group_member(num, record.generation, id);
                    ops.push(delete(key, Cond::Unconditional));
                }
                let key = keys::group_member(num, record.generation, &new.id);
                ops.push(sized_put(key, &GroupMemberValue::from_member(new))?);
                ops
            }
            Write::Offsets(offsets) => {
                let mut latest = BTreeMap::new();
                for (at, offset) in offsets {
                    latest.insert(keys::group_offset(num, *at), offset);
                }
                let mut ops = Vec::new();
                for (key, offset) in latest {
                    ops.push(sized_put(key, &OffsetValue::from_offset(offset))?);
                }
                ops
            }
            Write::DeleteOffsets(offsets) => offsets
                .iter()
                .map(|at| keys::group_offset(num, *at))
                .collect::<BTreeSet<_>>()
                .into_iter()
                .map(|key| delete(key, Cond::Unconditional))
                .collect(),
            Write::DeleteGroup => return self.delete_group(name, hold).await,
        };
        Ok(self.commit(hold, ops).await?)
    }

    /// The group's offsets for the partitions asked, or all of them, at pulicat's newest state.
    pub async fn offsets(
        &self,
        num: GroupNum,
        asked: Option<&[TopicPartition]>,
    ) -> Result<Vec<StoredOffset>, StoreError> {
        let mut found = Vec::new();
        let Some(asked) = asked else {
            let prefix = keys::group_offsets(num);
            for entry in self.kv.scan_all(&prefix, Linearizable).await? {
                let at = keys::group_offset_at(&entry.key)
                    .ok_or_else(|| corrupt(&entry.key, "not an offset key"))?;
                found.push(stored(at, &entry)?);
            }
            return Ok(found);
        };
        for batch in asked.chunks(READ_BATCH) {
            let wanted: Vec<_> = batch
                .iter()
                .map(|at| keys::group_offset(num, *at))
                .collect();
            let read = self.kv.transact_get(&wanted, Linearizable).await?;
            for (at, entry) in batch.iter().zip(read) {
                if let Some(entry) = entry {
                    found.push(stored(*at, &entry)?);
                }
            }
        }
        Ok(found)
    }

    /// Deletes these offsets, each only if it is still at the version read, in transactions that
    /// each start with the check of the fence. An offset that was committed again or is already
    /// gone is left out.
    pub async fn expire(&self, hold: Hold, offsets: &[StoredOffset]) -> Result<Wrote, StoreError> {
        let fence = keys::group_fence(hold.num);
        let mut pending: Vec<&StoredOffset> = offsets.iter().collect();
        while !pending.is_empty() {
            let page = pending.len().min(MAX_OPS - 1);
            let mut ops = vec![check(fence.clone(), Cond::Version(hold.fence.0))];
            for stored in &pending[..page] {
                let key = keys::group_offset(hold.num, stored.at);
                ops.push(delete(key, Cond::Version(stored.version)));
            }
            match self.kv.submit_until_answered(ops).await?.outcome {
                Submitted::Committed { .. } => {
                    pending.drain(..page);
                }
                Submitted::Aborted { failed_op: 0, .. } => return Ok(Wrote::Fenced),
                Submitted::Aborted { failed_op, .. } => {
                    pending.remove(failed_op - 1);
                }
            }
        }
        Ok(Wrote::Committed)
    }

    /// Every group's number, name and record, as a replica holds them now (it may be behind).
    pub async fn list(&self) -> Result<Vec<Listed>, StoreError> {
        let found = self.kv.scan_all(keys::GROUPS_PREFIX, Stale).await?;
        let mut listed = Vec::with_capacity(found.len());
        for entry in found {
            let num = keys::group_num(&entry.key)
                .ok_or_else(|| corrupt(&entry.key, "not a group number"))?;
            let value =
                GroupValue::decode(entry.value.as_slice()).map_err(|e| corrupt(&entry.key, e))?;
            let name = value.name.clone();
            let record = value.into_record();
            listed.push(Listed { num, name, record });
        }
        Ok(listed)
    }

    /// Clears what is left of deleted groups whose name `owns` accepts: members, offsets, then the
    /// mark. Nothing is checked: the group's fence is gone, so no owner writes to these keys.
    pub async fn clear_deleted(&self, owns: impl Fn(&str) -> bool) -> Result<(), StoreError> {
        let marks = self
            .kv
            .scan_all(keys::DELETED_GROUPS_PREFIX, Linearizable)
            .await?;
        for mark in marks {
            let num = keys::deleted_group_num(&mark.key)
                .ok_or_else(|| corrupt(&mark.key, "not a deleted group"))?;
            let deleted = DeletedGroupValue::decode(mark.value.as_slice())
                .map_err(|e| corrupt(&mark.key, e))?;
            if !owns(&deleted.name) {
                continue;
            }
            for prefix in [keys::group_members(num), keys::group_offsets(num)] {
                let left = self.kv.scan_all(&prefix, Linearizable).await?;
                for page in left.chunks(READ_BATCH) {
                    let ops = page
                        .iter()
                        .map(|entry| delete(entry.key.clone(), Cond::Unconditional));
                    self.kv.submit_until_answered(ops.collect()).await?;
                }
            }
            let mark = delete(mark.key, Cond::Unconditional);
            self.kv.submit_until_answered(vec![mark]).await?;
        }
        Ok(())
    }
}

impl GroupTable {
    fn fence_value(&self, owner: &Broker) -> Vec<u8> {
        GroupFenceValue {
            node_id: owner.node_id.0,
            run: owner.run.0,
            load_ms: self.kv.now_ms(),
        }
        .encode_to_vec()
    }

    /// Deletes of every member key of the group that is not of the generation `keep`.
    async fn member_deletes(
        &self,
        num: GroupNum,
        keep: Option<i32>,
    ) -> Result<Vec<Op>, StoreError> {
        let (prefix, mut ops) = (keys::group_members(num), Vec::new());
        for entry in self.kv.scan_all(&prefix, Linearizable).await? {
            let (generation, _) = keys::group_member_at(&entry.key)
                .ok_or_else(|| corrupt(&entry.key, "not a member key"))?;
            if keep != Some(generation) {
                ops.push(delete(entry.key, Cond::Unconditional));
            }
        }
        Ok(ops)
    }

    /// Sends `ops` in transactions that each start with the check of the fence and stay within the
    /// limits, until one finds the group fenced.
    async fn commit(&self, hold: Hold, ops: Vec<Op>) -> Result<Wrote, StoreError> {
        let fence = keys::group_fence(hold.num);
        let mut ops = ops.into_iter().peekable();
        loop {
            let mut page = vec![check(fence.clone(), Cond::Version(hold.fence.0))];
            let mut bytes = page[0].encoded_len();
            while let Some(len) = ops.peek().map(Op::encoded_len) {
                if page.len() == MAX_OPS || bytes + len > MAX_BYTES {
                    break;
                }
                bytes += len;
                page.extend(ops.next());
            }
            match self.kv.submit_until_answered(page).await?.outcome {
                Submitted::Committed { .. } => {}
                Submitted::Aborted { failed_op: 0, .. } => return Ok(Wrote::Fenced),
                Submitted::Aborted { failed_op, .. } => {
                    return Err(unexpected(&fence, failed_op));
                }
            }
            if ops.peek().is_none() {
                return Ok(Wrote::Committed);
            }
        }
    }

    /// Removes the group's number, name and record, and the fence last of all, in one transaction.
    async fn delete_group(&self, name: &str, hold: Hold) -> Result<Wrote, WriteError> {
        let num = hold.num;
        let fence = keys::group_fence(num);
        let deleted = DeletedGroupValue {
            name: name.to_owned(),
            deleted_ms: self.kv.now_ms(),
        };
        let ops = vec![
            delete(fence.clone(), Cond::Version(hold.fence.0)),
            delete(keys::group_name(name), Cond::Unconditional),
            delete(keys::group(num), Cond::Unconditional),
            put(
                keys::deleted_group(num),
                deleted.encode_to_vec(),
                Cond::Absent,
            ),
        ];
        match self.kv.submit_until_answered(ops).await?.outcome {
            Submitted::Committed { .. } => Ok(Wrote::Committed),
            // The fence is gone when an earlier send of this transaction was applied.
            Submitted::Aborted { failed_op: 0, .. } => {
                let gone = self.kv.get(&fence, Linearizable).await?.is_none();
                Ok(if gone {
                    Wrote::Committed
                } else {
                    Wrote::Fenced
                })
            }
            Submitted::Aborted { failed_op, .. } => Err(unexpected(&fence, failed_op).into()),
        }
    }
}

fn record_put(name: &str, num: GroupNum, record: &GroupRecord) -> Result<Op, WriteError> {
    sized_put(keys::group(num), &GroupValue::from_record(name, record))
}

/// A put of `value` that is refused here when pulicat would refuse it.
fn sized_put(key: Vec<u8>, value: &impl prost::Message) -> Result<Op, WriteError> {
    if value.encoded_len() > MAX_VALUE {
        return Err(WriteError::TooLarge);
    }
    Ok(put(key, value.encode_to_vec(), Cond::Unconditional))
}

fn unexpected(fence: &[u8], failed_op: usize) -> StoreError {
    corrupt(
        fence,
        format!("a write aborted at operation {failed_op} while its fence held"),
    )
}

fn stored(at: TopicPartition, entry: &Entry) -> Result<StoredOffset, StoreError> {
    let value = OffsetValue::decode(entry.value.as_slice()).map_err(|e| corrupt(&entry.key, e))?;
    Ok(StoredOffset {
        at,
        offset: value.into_offset(),
        version: entry.version,
    })
}
