//! Snapshot and trim jobs.
use super::client::{Kind, Work};
use super::cluster::{Addr, Cluster, Msg, What};
use super::plan::{GRACE_MS, PART_BYTES, SnapStep, TIMEOUT, snapshot_location};
use pulicat_core::{
    CallId, ExtendResult, GarbageItem, Instant, KvState, LogPos, LogletConfig, LogletId,
    LogletLayout, Outbox, Publish, PutIfVersionOutcome, ReplicaRequest, ReplicaResult, SnapshotId,
    SnapshotManifest, SnapshotUpload, SnapshotWriter, StoreKey, StoreRequest, StoreResponse,
    StoredChain, TRIM_BATCH, Timed, WallTime, WriteError, chain_get_request,
};
use pulicat_sim::{SnapRequest, SnapResponse};

/// A defect of the admin or the janitor to inject.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AdminBug {
    /// Trim treats every piece of garbage as due, however young.
    TrimIgnoresGrace,
    /// The snapshot is published without completing its upload first.
    PublishBeforeComplete,
    /// Trim deletes without recording first that the deletion has started.
    TrimWithoutMark,
}

/// What the admin or the janitor asks of a store.
#[derive(Clone, Debug)]
pub(crate) enum AdminReq {
    /// A request for the chain store.
    Meta(StoreRequest),
    /// Delete the keys `from..=to` of the store that holds loglets of `config`.
    Trim {
        config: LogletConfig,
        from: StoreKey,
        to: StoreKey,
    },
    Snap(SnapRequest),
}

#[derive(Clone, Debug)]
pub(crate) enum AdminRes {
    Meta(Timed<StoreResponse>),
    Trim(Result<(), WriteError>),
    Snap(SnapResponse),
}

/// The steps of deleting garbage, in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TrimStep {
    /// Start the wait of the items that have none, and mark the due ones as being deleted.
    Mark,
    /// Delete their keys or objects.
    Delete,
    /// Take them out of the chain.
    Forget,
}
pub(crate) const TRIM_STEPS: usize = 3;

/// How long a store call waits for its answer before it is sent again.
pub(crate) const RETRY: u64 = 60_000_000;
/// How long the janitor waits before it looks at the chain again.
pub(crate) const POLL: u64 = 40_000_000;

/// A call of the admin or the janitor that has not been answered: its tag (a call id for a
/// replica call) and when it left.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Outstanding {
    tag: u64,
    sent: u64,
    call: bool,
}

impl Outstanding {
    fn call(call: CallId, now: Instant) -> Self {
        Self {
            tag: call.get(),
            sent: now.get(),
            call: true,
        }
    }
    fn store(tag: u64, now: Instant) -> Self {
        Self {
            tag,
            sent: now.get(),
            call: false,
        }
    }
}

/// Why the snapshot job reads the chain.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ReadFor {
    SealedEnd,
    Attempt,
    Publish,
    /// Start the wait of the garbage that the publish made.
    Stamp,
}

/// Why the snapshot job replaces the chain.
#[derive(Clone, Copy, Debug)]
pub(crate) enum WriteFor {
    Attempt,
    Publish,
    Stamp,
}

/// What the snapshot job waits for.
#[derive(Clone, Debug)]
pub(crate) enum SnapWant {
    Extend,
    Capture,
    ReadChain(ReadFor),
    Write(WriteFor, AdminReq),
    Begin,
    /// Upload part `n`, counted from 1.
    Put(u32),
    Complete,
    /// Read the object back after an unclear answer to the completion.
    Verify,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum SnapEnd {
    Published,
    Abandoned,
    Superseded,
}

/// A snapshot in progress.
pub(crate) struct SnapJob {
    /// Which snapshot of the plan this is.
    idx: usize,
    want: SnapWant,
    out: Option<Outstanding>,
    /// Nothing is sent before this time: the job is paused.
    resume_at: u64,
    replica: u8,
    after: LogletId,
    /// The end of the sealed segment `after`.
    p: LogPos,
    kv: Option<KvState>,
    id: Option<SnapshotId>,
    parts: Vec<Vec<u8>>,
    manifest: Option<SnapshotManifest>,
    upload: Option<SnapshotUpload>,
}

impl SnapJob {
    fn new(idx: usize) -> Self {
        Self {
            idx,
            want: SnapWant::Extend,
            out: None,
            resume_at: 0,
            replica: 0,
            after: LogletId::new(0),
            p: LogPos::new(0),
            kv: None,
            id: None,
            parts: Vec::new(),
            manifest: None,
            upload: None,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) enum TrimWant {
    Read,
    /// Replace the chain by one in which every item's wait has started.
    Stamp(StoreRequest),
    /// Replace the chain: to mark, or to forget.
    Write(TrimStep, StoreRequest),
    Delete,
    ReadForget,
}

/// Garbage being deleted.
pub(crate) struct TrimJob {
    want: TrimWant,
    out: Option<Outstanding>,
    items: Vec<GarbageItem>,
    /// The item being deleted, and the highest key of it not yet deleted.
    item: usize,
    hi: u64,
}

impl TrimJob {
    fn new() -> Self {
        Self {
            want: TrimWant::Read,
            out: None,
            items: Vec::new(),
            item: 0,
            hi: 0,
        }
    }
}

pub(crate) fn next_tag(this: &mut Cluster, c: usize) -> u64 {
    this.client_mut(c).bump_seq()
}

/// Sends a store call from client `c` and returns its tag.
pub(crate) fn call_store(
    this: &mut Cluster,
    c: usize,
    req: AdminReq,
    out: &mut Outbox<Msg, Addr>,
) -> u64 {
    let tag = next_tag(this, c);
    let admin = u8::try_from(c).unwrap_or(0);
    out.push((Msg::AdminCall { admin, tag, req }, Addr::Stores));
    tag
}

/// Sends what the snapshot job waits on, unless it is paused or still waiting for an answer.
pub(crate) fn snap_drive(this: &mut Cluster, c: usize, now: Instant, out: &mut Outbox<Msg, Addr>) {
    let Some(job) = this.client(c).snap() else {
        return;
    };
    if now.get() < job.resume_at {
        return;
    }
    let limit = |o: &Outstanding| if o.call { TIMEOUT } else { RETRY };
    if job
        .out
        .as_ref()
        .is_some_and(|o| now.get().saturating_sub(o.sent) < limit(o))
    {
        return;
    }
    let (want, old) = (job.want.clone(), job.out);
    let (replica, p) = (job.replica, job.p);
    let (id, upload) = (job.id, job.upload.clone());
    if let Some(o) = old.filter(|o| o.call) {
        this.supersede(CallId::new(o.tag));
    }
    let out_tag = match want {
        SnapWant::Extend => {
            let Some(chain) = this.chain_now() else {
                return;
            };
            let (after, new) = (chain.tail().loglet(), chain.tail().config().clone());
            let replica = this.next_replica(old.is_some().then_some(replica));
            let req = ReplicaRequest::Extend { after, new };
            let call = this.issue(c, replica, req, What::SnapExtend, replica, 0, now, out);
            if let Some(job) = this.client_mut(c).snap_mut() {
                (job.after, job.replica) = (after, replica);
            }
            Outstanding::call(call, now)
        }
        SnapWant::Capture => {
            let req = ReplicaRequest::Capture { at_least: p };
            let replica = if old.is_some() {
                this.next_replica(Some(replica))
            } else {
                replica
            };
            let call = this.issue(c, replica, req, What::SnapCapture, replica, 0, now, out);
            if let Some(job) = this.client_mut(c).snap_mut() {
                job.replica = replica;
            }
            Outstanding::call(call, now)
        }
        SnapWant::ReadChain(_) => {
            let tag = call_store(this, c, AdminReq::Meta(chain_get_request()), out);
            Outstanding::store(tag, now)
        }
        SnapWant::Write(_, req) => Outstanding::store(call_store(this, c, req, out), now),
        SnapWant::Begin | SnapWant::Put(_) | SnapWant::Complete | SnapWant::Verify => {
            let (Some(id), at) = (id, snapshot_location()) else {
                return;
            };
            let req = match (&want, upload) {
                (SnapWant::Begin, _) => SnapRequest::Begin { id, at },
                (SnapWant::Put(n), Some(up)) => {
                    let bytes = this.client(c).snap().and_then(|j| {
                        j.parts
                            .get(usize::try_from(*n).unwrap_or(0).wrapping_sub(1))
                    });
                    SnapRequest::PutPart {
                        up,
                        n: *n,
                        bytes: bytes.cloned().unwrap_or_default(),
                    }
                }
                (SnapWant::Complete, Some(up)) => SnapRequest::Complete { up },
                (SnapWant::Verify, _) => SnapRequest::Read {
                    id,
                    at,
                    offset: 0,
                    len: 1,
                },
                _ => return,
            };
            Outstanding::store(call_store(this, c, AdminReq::Snap(req), out), now)
        }
    };
    if let Some(job) = this.client_mut(c).snap_mut() {
        job.out = Some(out_tag);
    }
}

/// Sends whatever the snapshot job waits on now, into the world's outbox.
pub(crate) fn snap_kick(this: &mut Cluster, c: usize, now: Instant) {
    let mut out = Vec::new();
    snap_drive(this, c, now, &mut out);
    this.extend_outbox(out);
}

/// The job finished step `done` and waits on `next`. A pause in the plan starts here.
pub(crate) fn snap_step(
    this: &mut Cluster,
    c: usize,
    now: Instant,
    done: SnapStep,
    next: SnapWant,
) {
    let Some(idx) = this.client(c).snap().map(|job| job.idx) else {
        return;
    };
    if let Some(job) = this.client_mut(c).snap_mut() {
        job.want = next;
        job.out = None;
    }
    if done == SnapStep::Extend
        && let Some(nanos) = this.plan_mut().take_stall(idx)
        && now.get().saturating_add(nanos) <= this.horizon().quiet()
    {
        let n = this.replica_count() as u64;
        let replica = u8::try_from(this.rng_mut().below(n)).unwrap_or(0);
        this.push_stall(replica, nanos);
    }
    let following = match done {
        SnapStep::Extend => SnapStep::Capture,
        SnapStep::Capture => SnapStep::Attempt,
        SnapStep::Attempt => SnapStep::Upload,
        SnapStep::Upload | SnapStep::Publish => SnapStep::Publish,
    };
    if let Some(nanos) = this.plan_mut().take_pause(idx, done)
        && let Some(job) = this.client_mut(c).snap_mut()
    {
        job.resume_at = now.get().saturating_add(nanos);
    }
    this.client_mut(c).set_work(Work::Snapshot(following));
    snap_kick(this, c, now);
}

/// Ends the snapshot: published, or given up.
pub(crate) fn snap_end(this: &mut Cluster, c: usize, how: SnapEnd) {
    match how {
        SnapEnd::Published => this.counts_mut().snapshots_published += 1,
        SnapEnd::Abandoned => this.counts_mut().snapshots_abandoned += 1,
        SnapEnd::Superseded => this.counts_mut().snapshots_superseded += 1,
    }
    this.plan_mut().finish_snap();
    this.client_mut(c).set_snap(None);
    this.client_mut(c).set_work(Work::Idle);
}

/// The answer of a replica to the snapshot job's extend or capture.
pub(crate) fn snap_got_replica(
    this: &mut Cluster,
    c: usize,
    call: CallId,
    result: ReplicaResult,
    now: Instant,
) {
    let Some(job) = this.client_mut(c).snap_mut() else {
        return;
    };
    if job
        .out
        .as_ref()
        .is_none_or(|o| !o.call || o.tag != call.get())
    {
        return;
    }
    job.out = None;
    match (job.want.clone(), result) {
        (
            SnapWant::Extend,
            ReplicaResult::Extend(
                ExtendResult::Extended { .. } | ExtendResult::AlreadyExtended { .. },
            ),
        ) => {
            job.want = SnapWant::ReadChain(ReadFor::SealedEnd);
        }
        (SnapWant::Capture, ReplicaResult::Captured(kv)) => {
            job.kv = Some(kv);
            snap_step(
                this,
                c,
                now,
                SnapStep::Capture,
                SnapWant::ReadChain(ReadFor::Attempt),
            );
            return;
        }
        _ => {}
    }
    snap_kick(this, c, now);
}

/// The answer of a store to a call of the admin or the janitor.
pub(crate) fn admin_told(this: &mut Cluster, c: usize, tag: u64, res: AdminRes, now: Instant) {
    match this.client(c).kind() {
        Kind::Admin => snap_got_store(this, c, tag, res, now),
        Kind::Janitor => trim_got(this, c, tag, res, now),
        Kind::Writer | Kind::Reader => {}
    }
}

pub(crate) fn snap_got_store(this: &mut Cluster, c: usize, tag: u64, res: AdminRes, now: Instant) {
    let bug = this.admin_bug();
    let Some(job) = this.client_mut(c).snap_mut() else {
        return;
    };
    if job.out.as_ref().is_none_or(|o| o.call || o.tag != tag) {
        return;
    }
    job.out = None;
    let want = job.want.clone();
    match (want, res) {
        (
            SnapWant::ReadChain(why),
            AdminRes::Meta(Timed {
                value: StoreResponse::Get(Ok(Some(stored))),
                at: Some(at),
            }),
        ) => {
            if let Ok(sc) = StoredChain::from_stored(&stored) {
                snap_chain(this, c, now, why, &sc, at);
                return;
            }
        }
        (
            SnapWant::Write(why, _),
            AdminRes::Meta(Timed {
                value: StoreResponse::PutIfVersion(Ok(PutIfVersionOutcome::Written(_))),
                ..
            }),
        ) => match why {
            WriteFor::Attempt => {
                snap_begin_upload(this, c, now);
                return;
            }
            WriteFor::Publish => job.want = SnapWant::ReadChain(ReadFor::Stamp),
            WriteFor::Stamp => {
                this.counts_mut().stamped += 1;
                snap_end(this, c, SnapEnd::Published);
                return;
            }
        },
        (
            SnapWant::Write(why, _),
            AdminRes::Meta(Timed {
                value: StoreResponse::PutIfVersion(_),
                ..
            }),
        ) => {
            job.want = SnapWant::ReadChain(match why {
                WriteFor::Attempt => ReadFor::Attempt,
                WriteFor::Publish => ReadFor::Publish,
                WriteFor::Stamp => ReadFor::Stamp,
            });
        }
        (SnapWant::Begin, AdminRes::Snap(SnapResponse::Begin(Ok(up)))) => {
            job.upload = Some(up);
            job.want = SnapWant::Put(1);
        }
        (SnapWant::Put(n), AdminRes::Snap(SnapResponse::PutPart(Ok(())))) => {
            if usize::try_from(n).unwrap_or(0) < job.parts.len() {
                job.want = SnapWant::Put(n + 1);
            } else if bug == Some(AdminBug::PublishBeforeComplete) {
                snap_step(
                    this,
                    c,
                    now,
                    SnapStep::Upload,
                    SnapWant::ReadChain(ReadFor::Publish),
                );
                return;
            } else {
                job.want = SnapWant::Complete;
            }
        }
        (SnapWant::Complete, AdminRes::Snap(SnapResponse::Complete(Ok(()))))
        | (SnapWant::Verify, AdminRes::Snap(SnapResponse::Read(Ok(Some(_))))) => {
            snap_step(
                this,
                c,
                now,
                SnapStep::Upload,
                SnapWant::ReadChain(ReadFor::Publish),
            );
            return;
        }
        (SnapWant::Complete, AdminRes::Snap(SnapResponse::Complete(Err(_)))) => {
            job.want = SnapWant::Verify;
        }
        (SnapWant::Verify, AdminRes::Snap(SnapResponse::Read(Ok(None)))) => {
            job.want = SnapWant::Complete;
        }
        _ => {}
    }
    snap_kick(this, c, now);
}

/// The snapshot job read the chain for `why`, at time `at` of the store's clock.
pub(crate) fn snap_chain(
    this: &mut Cluster,
    c: usize,
    now: Instant,
    why: ReadFor,
    sc: &StoredChain,
    at: WallTime,
) {
    let chain = sc.chain();
    let Some(job) = this.client_mut(c).snap_mut() else {
        return;
    };
    let attempt = |id| {
        chain
            .garbage()
            .iter()
            .find(|g| matches!(g.item(), GarbageItem::Snapshot { id: i, .. } if Some(*i) == id))
    };
    match why {
        ReadFor::SealedEnd => {
            let sealed = chain.sealed().iter().find(|s| s.loglet() == job.after);
            if let Some(end) = sealed.map(pulicat_core::SealedSegment::end) {
                job.p = end;
                snap_step(this, c, now, SnapStep::Extend, SnapWant::Capture);
                return;
            }
            job.want = SnapWant::Extend;
        }
        ReadFor::Attempt => {
            if attempt(job.id).is_some() {
                snap_begin_upload(this, c, now);
                return;
            }
            if let Ok((next, id)) = chain.with_attempt(snapshot_location())
                && let Ok(req) = sc.replace_request(&next)
            {
                job.id = Some(id);
                job.want = SnapWant::Write(WriteFor::Attempt, AdminReq::Meta(req));
            }
        }
        ReadFor::Publish => {
            let Some(m) = job.manifest.clone() else {
                return;
            };
            match chain.published(&m) {
                Publish::Done => job.want = SnapWant::ReadChain(ReadFor::Stamp),
                Publish::Next(next) => {
                    if let Ok(req) = sc.replace_request(&next) {
                        job.want = SnapWant::Write(WriteFor::Publish, AdminReq::Meta(req));
                    }
                }
                Publish::Abandoned => {
                    snap_end(this, c, SnapEnd::Abandoned);
                    return;
                }
                Publish::Superseded => {
                    snap_end(this, c, SnapEnd::Superseded);
                    return;
                }
            }
        }
        ReadFor::Stamp => {
            let Some(Ok(req)) = chain.stamped(at).map(|next| sc.replace_request(&next)) else {
                snap_end(this, c, SnapEnd::Published);
                return;
            };
            job.want = SnapWant::Write(WriteFor::Stamp, AdminReq::Meta(req));
        }
    }
    snap_kick(this, c, now);
}

/// The attempt is in the chain: cut the captured state into the parts of the object and
/// start uploading them.
pub(crate) fn snap_begin_upload(this: &mut Cluster, c: usize, now: Instant) {
    let Some(job) = this.client_mut(c).snap_mut() else {
        return;
    };
    let (Some(kv), Some(id)) = (job.kv.clone(), job.id) else {
        return;
    };
    let covers = kv.applied();
    let mut writer = SnapshotWriter::new(kv, id, PART_BYTES);
    job.parts = writer.by_ref().collect();
    let (bytes, parts, sum) = writer.finish();
    job.manifest = Some(SnapshotManifest::new(
        id,
        covers,
        snapshot_location(),
        bytes,
        parts,
        sum,
    ));
    snap_step(this, c, now, SnapStep::Attempt, SnapWant::Begin);
}

/// The snapshot job: when the next snapshot of the plan is due and nothing else of the
/// admin's is running, take it. The admin does one job at a time, the extends of the plan
/// and the snapshots alike, and each snapshot runs these steps with `this.plan.snaps`
/// giving the pauses:
/// 1. Extend the current tail with the same configuration through a replica. `P` is the end
///    of the sealed segment the extend names as `after`.
/// 2. Capture a state at or past `P` from a replica; `Q` is its applied position.
/// 3. Replace the chain, version-checked, with `with_attempt`. On a version mismatch read
///    the chain and try again; after an indeterminate answer read it and see whether the
///    attempt is there.
/// 4. Upload the object: begin, one put per part of a `SnapshotWriter` over the captured
///    state, then complete. After an unclear answer to the completion, read the object back.
/// 5. Replace the chain, version-checked, with `published`, and loop until it is `Done`;
///    `Abandoned` or `Superseded` give the snapshot up and the attempt stays garbage.
/// 6. Read the chain and replace it, version-checked, with `stamped`, at the store's time on that
///    read. This starts the wait of the new garbage.
///
/// Every step lives in the client's `snap`, so a crash loses it and the plan starts the snapshot
/// again.
pub(crate) fn snapshot_tick(
    this: &mut Cluster,
    c: usize,
    now: Instant,
    out: &mut Outbox<Msg, Addr>,
) {
    if !this.client(c).has_snap() {
        let Some(spec) = this.plan().pending_snap() else {
            return;
        };
        if now.get() < spec.at() {
            return;
        }
        let idx = this.plan().snaps_done();
        this.client_mut(c).set_snap(Some(SnapJob::new(idx)));
        this.client_mut(c)
            .set_work(Work::Snapshot(SnapStep::Extend));
    }
    snap_drive(this, c, now, out);
}

/// Sends the janitor's next request, unless one is out.
pub(crate) fn trim_drive(this: &mut Cluster, c: usize, now: Instant, out: &mut Outbox<Msg, Addr>) {
    let Some(job) = this.client(c).trim() else {
        return;
    };
    if job
        .out
        .is_some_and(|o| now.get().saturating_sub(o.sent) < RETRY)
    {
        return;
    }
    let req = match &job.want {
        TrimWant::Read | TrimWant::ReadForget => AdminReq::Meta(chain_get_request()),
        TrimWant::Stamp(req) | TrimWant::Write(_, req) => AdminReq::Meta(req.clone()),
        TrimWant::Delete => match job.items.get(job.item) {
            Some(GarbageItem::Loglet(seg)) => {
                let layout = LogletLayout::new(seg.loglet(), seg.start());
                let lo = job
                    .hi
                    .saturating_sub(TRIM_BATCH as u64 - 1)
                    .max(seg.start().get());
                AdminReq::Trim {
                    config: seg.config().clone(),
                    from: layout.slot_key(LogPos::new(lo)),
                    to: layout.slot_key(LogPos::new(job.hi)),
                }
            }
            Some(GarbageItem::Snapshot { id, at }) => AdminReq::Snap(SnapRequest::Delete {
                id: *id,
                at: at.clone(),
            }),
            None => return,
        },
    };
    let tag = call_store(this, c, req, out);
    if let Some(job) = this.client_mut(c).trim_mut() {
        job.out = Some(Outstanding::store(tag, now));
    }
}

pub(crate) fn trim_kick(this: &mut Cluster, c: usize, now: Instant) {
    let mut out = Vec::new();
    trim_drive(this, c, now, &mut out);
    this.extend_outbox(out);
}

/// Points the job at the first batch of the item it deletes next.
pub(crate) fn trim_item(this: &mut Cluster, c: usize, item: usize) {
    let Some(job) = this.client_mut(c).trim_mut() else {
        return;
    };
    job.item = item;
    if let Some(GarbageItem::Loglet(seg)) = job.items.get(item) {
        job.hi = seg.end().get();
    }
}

pub(crate) fn trim_end(this: &mut Cluster, c: usize, now: Instant) {
    if let Some(job) = this.client_mut(c).take_trim() {
        for item in &job.items {
            match item {
                GarbageItem::Loglet(_) => this.counts_mut().loglets_trimmed += 1,
                GarbageItem::Snapshot { .. } => this.counts_mut().snapshot_objects_trimmed += 1,
            }
        }
    }
    this.client_mut(c).set_work(Work::Idle);
    this.set_janitor_next(now.get().saturating_add(POLL));
}

pub(crate) fn trim_got(this: &mut Cluster, c: usize, tag: u64, res: AdminRes, now: Instant) {
    let bug = this.admin_bug();
    let grace = if bug == Some(AdminBug::TrimIgnoresGrace) {
        0
    } else {
        GRACE_MS
    };
    let Some(job) = this.client_mut(c).trim_mut() else {
        return;
    };
    if job.out.is_none_or(|o| o.tag != tag) {
        return;
    }
    job.out = None;
    let want = job.want.clone();
    match (want, res) {
        (
            TrimWant::Read,
            AdminRes::Meta(Timed {
                value: StoreResponse::Get(Ok(found)),
                at: Some(at),
            }),
        ) => {
            let Some(sc) = found.and_then(|s| StoredChain::from_stored(&s).ok()) else {
                return trim_kick(this, c, now);
            };
            if let Some(next) = sc.chain().stamped(at)
                && let Ok(req) = sc.replace_request(&next)
            {
                job.want = TrimWant::Stamp(req);
                return trim_kick(this, c, now);
            }
            let items: Vec<GarbageItem> = sc
                .chain()
                .due(at, grace)
                .iter()
                .map(|g| g.item().clone())
                .collect();
            if items.is_empty() {
                this.client_mut(c).set_trim(None);
                this.client_mut(c).set_work(Work::Idle);
                this.set_janitor_next(now.get().saturating_add(POLL));
                return;
            }
            job.items = items;
            let marked = sc.chain().marked(&job.items);
            match marked.map(|next| sc.replace_request(&next)) {
                Some(Ok(req)) if bug != Some(AdminBug::TrimWithoutMark) => {
                    job.want = TrimWant::Write(TrimStep::Mark, req);
                }
                _ => {
                    job.want = TrimWant::Delete;
                    this.client_mut(c).set_work(Work::Trim(TrimStep::Delete));
                    trim_item(this, c, 0);
                }
            }
        }
        (
            TrimWant::Stamp(_),
            AdminRes::Meta(Timed {
                value: StoreResponse::PutIfVersion(answer),
                ..
            }),
        ) => {
            job.want = TrimWant::Read;
            let written = matches!(answer, Ok(PutIfVersionOutcome::Written(_)));
            this.counts_mut().stamped += u64::from(written);
        }
        (
            TrimWant::Write(step, _),
            AdminRes::Meta(Timed {
                value: StoreResponse::PutIfVersion(Ok(PutIfVersionOutcome::Written(_))),
                ..
            }),
        ) => match step {
            TrimStep::Mark => {
                job.want = TrimWant::Delete;
                this.client_mut(c).set_work(Work::Trim(TrimStep::Delete));
                trim_item(this, c, 0);
            }
            _ => return trim_end(this, c, now),
        },
        (
            TrimWant::Write(step, _),
            AdminRes::Meta(Timed {
                value: StoreResponse::PutIfVersion(_),
                ..
            }),
        ) => {
            job.want = if step == TrimStep::Mark {
                TrimWant::Read
            } else {
                TrimWant::ReadForget
            };
        }
        (TrimWant::Delete, AdminRes::Trim(Ok(()))) => {
            let batch_start = match job.items.get(job.item) {
                Some(GarbageItem::Loglet(seg)) => {
                    let lo = job.hi.saturating_sub(TRIM_BATCH as u64 - 1);
                    (lo > seg.start().get()).then(|| lo.saturating_sub(1))
                }
                _ => None,
            };
            trim_next(this, c, batch_start, now);
            return;
        }
        (TrimWant::Delete, AdminRes::Snap(SnapResponse::Delete(Ok(())))) => {
            trim_next(this, c, None, now);
            return;
        }
        (
            TrimWant::ReadForget,
            AdminRes::Meta(Timed {
                value: StoreResponse::Get(Ok(found)),
                ..
            }),
        ) => {
            let Some(sc) = found.and_then(|s| StoredChain::from_stored(&s).ok()) else {
                return trim_kick(this, c, now);
            };
            match sc
                .chain()
                .forgotten(&job.items)
                .map(|n| sc.replace_request(&n))
            {
                Some(Ok(req)) => job.want = TrimWant::Write(TrimStep::Forget, req),
                _ => return trim_end(this, c, now),
            }
        }
        _ => {}
    }
    trim_kick(this, c, now);
}

/// One batch is deleted: go on with the lower keys of the item (`lower` is the next
/// highest key), or with the next item, or forget them all.
pub(crate) fn trim_next(this: &mut Cluster, c: usize, lower: Option<u64>, now: Instant) {
    let Some(job) = this.client_mut(c).trim_mut() else {
        return;
    };
    if let Some(hi) = lower {
        job.hi = hi;
    } else if job.item + 1 < job.items.len() {
        let next = job.item + 1;
        trim_item(this, c, next);
    } else {
        job.want = TrimWant::ReadForget;
        this.client_mut(c).set_work(Work::Trim(TrimStep::Forget));
    }
    trim_kick(this, c, now);
}

/// The trim job, run by the janitor:
/// 1. Read the chain. If the wait of an item has not started, replace the chain, version-checked,
///    with `stamped` and read it again. Then take `due(at, GRACE_MS)`. The time is the store's on
///    that read, both times.
/// 2. Replace the chain, version-checked, with `marked(due items)`.
/// 3. Delete each item: a loglet's keys `start..=end` (the seal marker included) in the store
///    of its configuration, highest first, in runs of at most 50 keys; or the snapshot
///    object.
/// 4. Read the chain and replace it with `forgotten(items)`.
pub(crate) fn janitor_tick(
    this: &mut Cluster,
    c: usize,
    now: Instant,
    out: &mut Outbox<Msg, Addr>,
) {
    if !this.client(c).has_trim() {
        if now.get() < this.janitor_next() {
            return;
        }
        this.client_mut(c).set_trim(Some(TrimJob::new()));
        this.client_mut(c).set_work(Work::Trim(TrimStep::Mark));
    }
    trim_drive(this, c, now, out);
}

pub(crate) fn admin_tick(this: &mut Cluster, c: usize, now: Instant, out: &mut Outbox<Msg, Addr>) {
    if this.client(c).has_snap() {
        snapshot_tick(this, c, now, out);
        return;
    }
    if !this.plan().has_round()
        && let Some(at) = this.plan().next_extend_at()
        && now.get() >= at
        && let Some(after) = this.tail_now()
    {
        let new = this.next_config();
        this.plan_mut().start_round(after, new);
    }
    let Some((old, after, new, due)) = this.plan().round_wait(now) else {
        snapshot_tick(this, c, now, out);
        return;
    };
    if !due {
        return;
    }
    let previous = old.and_then(|o| this.call_replica(o));
    if let Some(old) = old {
        this.supersede(old);
    }
    let replica = this.next_replica(previous);
    let what = What::Extend {
        round: this.plan().done(),
        after,
    };
    let call = this.issue(
        c,
        replica,
        ReplicaRequest::Extend { after, new },
        what,
        replica,
        0,
        now,
        out,
    );
    this.plan_mut().set_round_call(call, now);
}
