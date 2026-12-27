//! The admin calls of one server: `Extend`, `Snapshot` and `Trim`, run against the replica's
//! driver, the chain record and the stores.
//!
//! `Extend` checks the new loglet before the request reaches the replica. A loglet on a backend
//! the process does not run, or with a table name or prefix it cannot use, is refused with
//! `INVALID_ARGUMENT`; one whose storage cannot be read (a missing table or bucket, or an
//! unreachable backend) is refused with `FAILED_PRECONDITION`. In both cases nothing is written,
//! so the log stays as it was and a later `Extend` can name other storage. The replica refuses an
//! `Extend` that does not fit in the chain record with `FAILED_PRECONDITION`, before the seal
//! unless the record grew during the call. While the tail is sealed, by this call or an earlier
//! one, writes wait until a `Trim` and one more `Extend`.
use crate::BoxError;
use crate::config::Config;
use crate::convert::extend_result;
use crate::driver::Handle;
use crate::env::{DynSnapshotStore, Encoder, Env};
use crate::pb;
use crate::snapshots::{
    Shared, Step, read_chain, retry, stamp_garbage, store_time, update_chain, upload_parts,
    write_again,
};
use crate::stores::{AnyStore, StoreFactory};
use crate::telemetry::Telemetry;
use pulicat_adapters::{S3SnapshotStore, connect_s3};
use pulicat_core::{
    Chain, GarbageItem, Publish, ReplicaRequest, ReplicaResult, SNAPSHOT_PART_BYTES,
    SnapshotLocation, SnapshotManifest, SnapshotWriter, StoreKey, StoreRequest, StoreResponse,
    TrimError,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tonic::Status;

/// Runs the admin calls: holds the handle to the driver, the factory that builds loglet stores,
/// the meta store that holds the chain record, and the snapshot settings when there are any.
#[derive(Clone, Debug)]
pub struct PulicatAdmin {
    driver: Handle,
    factory: StoreFactory,
    meta: Arc<AnyStore>,
    snapshots: Option<Arc<SnapshotAdmin>>,
}

impl PulicatAdmin {
    /// `factory` builds the stores `Extend` checks a new loglet against and `Trim` deletes
    /// from; `meta` holds the chain record. Without `snapshots`, `Snapshot` and `Trim` answer
    /// `FAILED_PRECONDITION`.
    pub fn new(
        driver: Handle,
        factory: StoreFactory,
        meta: Arc<AnyStore>,
        snapshots: Option<Arc<SnapshotAdmin>>,
    ) -> Self {
        Self {
            driver,
            factory,
            meta,
            snapshots,
        }
    }

    /// The metrics of the server the calls run on.
    pub fn telemetry(&self) -> &Telemetry {
        self.driver.telemetry()
    }

    fn snapshot_admin(&self) -> Result<&SnapshotAdmin, Status> {
        self.snapshots.as_deref().ok_or_else(|| {
            Status::failed_precondition(
                "no snapshot bucket is configured (PULICAT_SNAPSHOT_BUCKET)",
            )
        })
    }

    /// `Admin.Extend`: checks that the new loglet's storage can be used, then runs the request
    /// on the replica.
    pub async fn extend(&self, req: ReplicaRequest) -> Result<ReplicaResult, Status> {
        if let ReplicaRequest::Extend { new, .. } = &req {
            self.factory.check(new).await?;
        }
        Ok(self.driver.call(req).await?)
    }

    /// `Admin.Snapshot`: seals the tail loglet, captures the state past it, registers the attempt
    /// in the chain, uploads the object and publishes it. If nothing was committed and the chain
    /// was not extended since the published snapshot, answers with that one and changes nothing.
    pub async fn snapshot(&self) -> Result<pb::SnapshotResponse, Status> {
        let admin = self.snapshot_admin()?;
        let (driver, meta) = (&self.driver, &*self.meta);
        let _guard = admin.gate.acquire()?;
        let chain = read_chain(meta).await?;
        // This replica may not have applied another server's commits yet, so the stores decide
        // whether there is something new. A chain's first loglet never starts past its snapshot,
        // so with no sealed loglet listed the tail holds every position the snapshot does not
        // cover, and there is no loglet to retire. Slots fill in order and a seal takes the next
        // one: when the first slot past the snapshot is empty, no later entry exists and the tail
        // is open. A failed read decides nothing, and the snapshot goes on.
        if let Some(m) = chain.snapshot()
            && chain.sealed().is_empty()
            && let Ok(store) = self.factory.build(chain.tail().config())
        {
            let key = StoreKey::for_slot(chain.tail().loglet(), m.covers());
            let slot = store.execute(StoreRequest::Get { key }).await;
            if slot.value == StoreResponse::Get(Ok(None)) {
                return Ok(self.answer(m, &chain));
            }
        }
        let extend = ReplicaRequest::Extend {
            after: chain.tail().loglet(),
            new: chain.tail().config().clone(),
        };
        extend_result(driver.call(extend).await?)?;
        let at_least = read_chain(meta).await?.tail().start();
        let ReplicaResult::Captured(kv) = driver.call(ReplicaRequest::Capture { at_least }).await?
        else {
            return Err(Status::unavailable("the state cannot be captured now"));
        };
        let covers = kv.applied();
        let (_, id) = update_chain(meta, |c, _| {
            c.with_attempt(admin.location.clone())
                .map(|(next, id)| Step::Claim(next, id))
                .map_err(|e| Status::internal(format!("the attempt cannot be recorded: {e:?}")))
        })
        .await?;

        let writer = SnapshotWriter::new(kv, id, SNAPSHOT_PART_BYTES);
        let writer = Arc::new(Mutex::new(Some(writer)));
        let (store, at, rate) = (&*admin.store, &admin.location, admin.bytes_per_sec);
        let parts = Shared(Arc::clone(&writer));
        upload_parts(store, id, at, parts, rate, admin.encoder)
            .await
            .map_err(|e| Status::unavailable(format!("the upload failed: {e:?}")))?;
        let finished = writer.lock().ok().and_then(|mut w| w.take());
        let (bytes, count, checksum) = finished
            .ok_or_else(|| Status::internal("the snapshot writer is gone"))?
            .finish();
        let manifest = SnapshotManifest::new(id, covers, at.clone(), bytes, count, checksum);

        let (chain, ()) = update_chain(meta, |c, _| match c.published(&manifest) {
            Publish::Next(next) => Ok(Step::Write(next, ())),
            Publish::Done => Ok(Step::Keep(())),
            Publish::Abandoned | Publish::Superseded => {
                Err(Status::aborted("the chain refuses it"))
            }
        })
        .await?;
        // The snapshot stands whether or not this works: the next trim stamps what is left.
        let chain = stamp_garbage(meta).await.unwrap_or_else(|error| {
            tracing::warn!(%error, "the grace of the new garbage starts only at the next trim");
            chain
        });
        Ok(self.answer(&manifest, &chain))
    }

    /// The answer that names `m`, the snapshot `chain` publishes.
    fn answer(&self, m: &SnapshotManifest, chain: &Chain) -> pb::SnapshotResponse {
        let (id, at) = (m.id().get(), m.at());
        let (bucket, prefix) = (at.bucket.as_str(), at.prefix.as_str());
        let virtual_table = self.factory.virtual_table.as_str();
        pb::SnapshotResponse {
            covers: m.covers().get(),
            snapshot_id: id,
            bytes: m.bytes(),
            location: format!("s3://{bucket}/{prefix}/vt:{virtual_table}/snap:{id}"),
            chain_version: chain.version().get(),
        }
    }

    /// `Admin.Trim`: starts the grace period of garbage that has none yet, marks the garbage past
    /// it as being deleted, deletes that from storage, then removes it from the chain. Every time
    /// is the meta store's.
    pub async fn trim(&self) -> Result<pb::TrimResponse, Status> {
        let admin = self.snapshot_admin()?;
        let (meta, factory) = (&*self.meta, &self.factory);
        let grace_ms = u64::try_from(admin.grace.as_millis()).unwrap_or(u64::MAX);
        stamp_garbage(meta).await?;
        let (_, items) = update_chain(meta, |c, at| {
            let due: Vec<GarbageItem> = c
                .due(store_time(at)?, grace_ms)
                .iter()
                .map(|g| g.item().clone())
                .collect();
            Ok(match c.marked(&due) {
                Some(next) => Step::Write(next, due),
                None => Step::Keep(due),
            })
        })
        .await?;
        for item in &items {
            delete_item(admin, factory, item).await?;
        }
        let (chain, ()) = update_chain(meta, |c, _| {
            Ok(c.forgotten(&items)
                .map_or(Step::Keep(()), |next| Step::Write(next, ())))
        })
        .await?;
        let waiting = chain.garbage().iter().map(|g| pb::Waiting {
            item: Some(item_pb(g.item())),
            ready_at_unix_ms: g.since().get().saturating_add(grace_ms),
        });
        Ok(pb::TrimResponse {
            deleted: items.iter().map(item_pb).collect(),
            waiting: waiting.collect(),
            chain_version: chain.version().get(),
        })
    }
}

/// Allows one snapshot at a time in a process.
#[derive(Clone, Debug, Default)]
pub struct SnapshotGate {
    busy: Arc<AtomicBool>,
}

/// Held while a snapshot runs; dropping it lets the next one start.
#[derive(Debug)]
pub struct GateGuard {
    busy: Arc<AtomicBool>,
}

impl Drop for GateGuard {
    fn drop(&mut self) {
        self.busy.store(false, Ordering::SeqCst);
    }
}

impl SnapshotGate {
    pub fn new() -> Self {
        Self::default()
    }

    /// The guard, or `UNAVAILABLE` while another snapshot holds it.
    pub fn acquire(&self) -> Result<GateGuard, Status> {
        match self
            .busy
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        {
            Ok(_) => Ok(GateGuard {
                busy: Arc::clone(&self.busy),
            }),
            Err(_) => Err(Status::unavailable("another snapshot is already running")),
        }
    }
}

/// Everything the admin calls `Snapshot` and `Trim` need beyond the driver and the chain.
#[derive(Debug)]
pub struct SnapshotAdmin {
    pub store: Arc<dyn DynSnapshotStore>,
    pub encoder: Encoder,
    pub location: SnapshotLocation,
    pub bytes_per_sec: u64,
    pub grace: Duration,
    pub gate: SnapshotGate,
}

fn item_pb(item: &GarbageItem) -> pb::GarbageItem {
    pb::GarbageItem {
        item: Some(match item {
            GarbageItem::Loglet(s) => pb::garbage_item::Item::Loglet(s.loglet().get()),
            GarbageItem::Snapshot { id, .. } => pb::garbage_item::Item::Snapshot(id.get()),
        }),
    }
}

/// Deletes what one garbage item names from storage.
async fn delete_item(
    admin: &SnapshotAdmin,
    factory: &StoreFactory,
    item: &GarbageItem,
) -> Result<(), Status> {
    match item {
        GarbageItem::Loglet(s) => {
            let store = factory
                .build(s.config())
                .map_err(Status::failed_precondition)?;
            let slot = |pos| StoreKey::for_slot(s.loglet(), pos);
            let again = |e: &TrimError| matches!(e, TrimError::Unavailable | TrimError::Throttled);
            retry(|| store.delete_run(slot(s.start()), slot(s.end())), again)
                .await
                .map_err(|e| match e {
                    TrimError::Denied => Status::permission_denied(format!(
                        "the backend refuses to delete loglet {}; its mark stays in the chain",
                        s.loglet().get()
                    )),
                    TrimError::Refused => Status::internal("the loglet's slot range was refused"),
                    TrimError::Unavailable | TrimError::Throttled => {
                        Status::unavailable("the loglet cannot be deleted now")
                    }
                })
        }
        GarbageItem::Snapshot { id, at } => retry(|| admin.store.delete(*id, at), write_again)
            .await
            .map_err(|_| Status::unavailable("the snapshot object cannot be deleted now")),
    }
}

/// The snapshot store and settings `config` asks for; `None` when it names no snapshot bucket,
/// or when `env` supplies stores and none for snapshots.
pub fn admin_from(config: &Config, env: &Env) -> Result<Option<Arc<SnapshotAdmin>>, BoxError> {
    let Some(bucket) = &config.snapshot_bucket else {
        return Ok(None);
    };
    let store: Arc<dyn DynSnapshotStore> = if let Some(injected) = &env.backend {
        let Some(store) = &injected.snapshots else {
            return Ok(None);
        };
        Arc::clone(store)
    } else {
        let client = connect_s3(&config.snapshot_endpoint, bucket)?;
        Arc::new(S3SnapshotStore::new(client, config.virtual_table.clone()))
    };
    Ok(Some(Arc::new(SnapshotAdmin {
        store,
        encoder: env.encoder,
        location: SnapshotLocation {
            bucket: bucket.clone(),
            prefix: config.snapshot_prefix.clone(),
        },
        bytes_per_sec: config.snapshot_bytes_per_sec,
        grace: config.trim_grace,
        gate: SnapshotGate::new(),
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_second_snapshot_while_one_runs_is_unavailable() {
        let gate = SnapshotGate::new();
        let first = gate.acquire().unwrap();
        let second = gate.acquire().unwrap_err();
        assert_eq!(second.code(), tonic::Code::Unavailable);
        drop(first);
        assert!(gate.acquire().is_ok());
    }
}
