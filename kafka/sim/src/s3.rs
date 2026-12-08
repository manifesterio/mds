//! A fake object store: objects by key, put, get and delete. It has no way to list keys.

use std::collections::BTreeMap;

use crate::facts::ObjectKey;

/// One producer batch inside a segment object.
#[derive(Clone, Debug)]
pub struct BatchData {
    pub records: Vec<u64>,
}

/// A segment object: batches in the order they were written.
#[derive(Clone, Debug, Default)]
pub struct Segment {
    pub batches: Vec<BatchData>,
}

#[derive(Debug, Default)]
pub struct S3 {
    objects: BTreeMap<ObjectKey, (Segment, u64)>,
}

impl S3 {
    pub fn put(&mut self, key: ObjectKey, segment: Segment, tick: u64) {
        self.objects.insert(key, (segment, tick));
    }

    pub fn get(&self, key: ObjectKey) -> Option<&Segment> {
        self.objects.get(&key).map(|(s, _)| s)
    }

    /// The tick the object was written at.
    pub fn put_tick(&self, key: ObjectKey) -> Option<u64> {
        self.objects.get(&key).map(|(_, t)| *t)
    }

    pub fn delete(&mut self, key: ObjectKey) -> bool {
        self.objects.remove(&key).is_some()
    }
}
