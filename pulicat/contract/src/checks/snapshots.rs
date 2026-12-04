//! Snapshot objects: written once in parts, read back by ranges, deleted.
use crate::kit::blob;
use pulicat_core::{SnapshotId, SnapshotLocation, SnapshotStore, WriteError};

pub(crate) type Outcome = Result<(), String>;

/// The smallest size of any part of an upload but the last that every object store accepts.
const BIG_PART: usize = 5 * 1024 * 1024;
const SMALL_PART: usize = 1024;

fn name(id: SnapshotId) -> String {
    format!("snapshot {}", id.get())
}

/// Writes `parts` as one object and completes it.
async fn write_object<S: SnapshotStore>(
    store: &S,
    id: SnapshotId,
    at: &SnapshotLocation,
    parts: &[Vec<u8>],
) -> Result<Result<(), WriteError>, String> {
    let up = store
        .begin(id, at)
        .await
        .map_err(|e| format!("begin {} returned {e:?}", name(id)))?;
    for (n, part) in parts.iter().enumerate() {
        let n = u32::try_from(n).map_err(|e| e.to_string())?;
        store
            .put_part(&up, n, part.clone())
            .await
            .map_err(|e| format!("put_part {n} of {} returned {e:?}", name(id)))?;
    }
    Ok(store.complete(up).await)
}

async fn read_range<S: SnapshotStore>(
    store: &S,
    id: SnapshotId,
    at: &SnapshotLocation,
    offset: u64,
    len: usize,
) -> Result<Option<Vec<u8>>, String> {
    let len32 = u32::try_from(len).map_err(|e| e.to_string())?;
    store
        .read(id, at, offset, len32)
        .await
        .map_err(|e| format!("read {} at {offset}+{len} returned {e:?}", name(id)))
}

/// A read of `len` bytes at `offset` must return exactly `want`.
async fn expect_bytes<S: SnapshotStore>(
    store: &S,
    id: SnapshotId,
    at: &SnapshotLocation,
    offset: u64,
    len: usize,
    want: &[u8],
) -> Outcome {
    match read_range(store, id, at, offset, len).await? {
        Some(got) if got == want => Ok(()),
        Some(got) => Err(format!(
            "read {} at {offset}+{len}: expected {} bytes, got {} different bytes",
            name(id),
            want.len(),
            got.len()
        )),
        None => Err(format!(
            "read {} at {offset}+{len}: expected bytes, found no object",
            name(id)
        )),
    }
}

async fn expect_gone<S: SnapshotStore>(
    store: &S,
    id: SnapshotId,
    at: &SnapshotLocation,
) -> Outcome {
    match read_range(store, id, at, 0, 16).await? {
        None => Ok(()),
        Some(got) => Err(format!(
            "read {}: expected no object, got {} bytes",
            name(id),
            got.len()
        )),
    }
}

pub(crate) async fn snapshot_round_trips_by_ranges<S: SnapshotStore>(
    store: &S,
    at: &SnapshotLocation,
) -> Outcome {
    let id = SnapshotId::new(1);
    let (first, second) = (blob(BIG_PART, 1), blob(SMALL_PART, 2));
    let whole: Vec<u8> = [first.clone(), second.clone()].concat();
    let done = write_object(store, id, at, &[first, second]).await?;
    done.map_err(|e| format!("complete {} returned {e:?}", name(id)))?;
    let total = whole.len();
    let slice = |from: usize, to: usize| whole.get(from..to).unwrap_or_default().to_vec();
    expect_bytes(store, id, at, 0, 100, &slice(0, 100)).await?;
    let across = BIG_PART - 10;
    expect_bytes(
        store,
        id,
        at,
        across as u64,
        20,
        &slice(across, across + 20),
    )
    .await
    .map_err(|e| format!("across the part boundary: {e}"))?;
    expect_bytes(
        store,
        id,
        at,
        BIG_PART as u64,
        50,
        &slice(BIG_PART, BIG_PART + 50),
    )
    .await
    .map_err(|e| format!("in the last part: {e}"))?;
    expect_bytes(store, id, at, 0, total, &whole)
        .await
        .map_err(|e| format!("the whole object: {e}"))?;
    let near_end = total - 5;
    expect_bytes(store, id, at, near_end as u64, 100, &slice(near_end, total))
        .await
        .map_err(|e| format!("a range past the end: {e}"))
}

pub(crate) async fn snapshot_is_never_overwritten<S: SnapshotStore>(
    store: &S,
    at: &SnapshotLocation,
) -> Outcome {
    let id = SnapshotId::new(2);
    let first = blob(BIG_PART, 3);
    let done = write_object(store, id, at, &[first.clone(), blob(SMALL_PART, 4)]).await?;
    done.map_err(|e| format!("first complete of {} returned {e:?}", name(id)))?;
    let again = write_object(store, id, at, &[blob(BIG_PART, 5), blob(SMALL_PART, 6)]).await?;
    if again != Err(WriteError::Unavailable) {
        return Err(format!(
            "second complete of {}: expected Unavailable, got {again:?}",
            name(id)
        ));
    }
    expect_bytes(store, id, at, 0, 64, &first[..64])
        .await
        .map_err(|e| format!("after the refused complete: {e}"))?;
    let tail = blob(SMALL_PART, 4);
    expect_bytes(store, id, at, BIG_PART as u64, SMALL_PART, &tail)
        .await
        .map_err(|e| format!("after the refused complete, the last part: {e}"))
}

pub(crate) async fn missing_snapshot_reads_none<S: SnapshotStore>(
    store: &S,
    at: &SnapshotLocation,
) -> Outcome {
    expect_gone(store, SnapshotId::new(3), at).await
}

pub(crate) async fn deleted_snapshot_reads_none<S: SnapshotStore>(
    store: &S,
    at: &SnapshotLocation,
) -> Outcome {
    let id = SnapshotId::new(4);
    let done = write_object(store, id, at, &[blob(SMALL_PART, 7)]).await?;
    done.map_err(|e| format!("complete {} returned {e:?}", name(id)))?;
    expect_bytes(store, id, at, 0, 16, &blob(SMALL_PART, 7)[..16]).await?;
    store
        .delete(id, at)
        .await
        .map_err(|e| format!("delete {} returned {e:?}", name(id)))?;
    expect_gone(store, id, at).await
}

pub(crate) async fn deleting_a_missing_snapshot_is_fine<S: SnapshotStore>(
    store: &S,
    at: &SnapshotLocation,
) -> Outcome {
    let id = SnapshotId::new(5);
    store
        .delete(id, at)
        .await
        .map_err(|e| format!("delete of missing {} returned {e:?}", name(id)))?;
    Ok(())
}
