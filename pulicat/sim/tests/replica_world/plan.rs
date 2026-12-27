//! Horizon, fault config, snapshot plan, and extend plan.
use pulicat_core::{BucketName, Instant, KeyPrefix, LogletConfig, LogletId, SnapshotLocation};
use pulicat_sim::{Rng, SimConfig, SnapshotFaults, StoreFaults, sub_seed};

/// How old a replica's cached chain may be before its log stops sending loglet requests.
pub(crate) const CHAIN_MAX_AGE: u64 = 400_000_000;
/// How long a piece of garbage waits before its deletion may start, in milliseconds.
pub(crate) const GRACE_MS: u64 = 600;
/// The clocks of two stores differ by less than this many milliseconds: the grace without the
/// largest age of a cached chain.
pub(crate) const STORE_CLOCKS_APART_MS: u64 = GRACE_MS - CHAIN_MAX_AGE / 1_000_000;
/// The largest delay of one message: the base delay plus the longest extra delay a fault adds.
pub(crate) const MAX_DELAY: u64 = 10_000_000;
pub(crate) const EXTRA_DELAY: u64 = 100_000_000;
/// Snapshot objects are uploaded in parts of this size, so a snapshot of a busy table has several.
pub(crate) const PART_BYTES: usize = 8192;
/// A deletion starts only after the loglet requests of a replica that read the old chain just
/// before the garbage was made have landed.
const _: () = assert!(GRACE_MS * 1_000_000 > CHAIN_MAX_AGE + MAX_DELAY + EXTRA_DELAY);

/// A client with no answer after this long asks another replica.
pub(crate) const TIMEOUT: u64 = 250_000_000;
/// Garbage that is this much older than the grace by the end of the run was never trimmed.
pub(crate) const STALE_SLACK_MS: u64 = 500;
/// How often a listing with more items than it returns is cut short, in parts per million.
pub(crate) const SHORT_PAGE_PPM: u32 = 150_000;

/// How long a run lasts, and when it changes.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Horizon {
    /// Whether the run takes snapshots, and has replicas stall.
    snapshots: bool,
    max: u64,
    /// Network and store faults stop at this time; the rest of the run is quiet.
    quiet: u64,
    /// Clients make no new requests from this time on.
    drain: u64,
}

impl Horizon {
    /// A run that takes snapshots is longer: the admin loses time to crashes, stalls and
    /// retries, and the faults must stop with time left for the last snapshot and its trim.
    pub(crate) fn of(snapshots: bool) -> Self {
        let max = if snapshots {
            6_000_000_000
        } else {
            2_000_000_000
        };
        Self {
            snapshots,
            max,
            quiet: max / 10 * if snapshots { 7 } else { 6 },
            drain: max / 100 * 75,
        }
    }

    pub(crate) fn snapshots(self) -> bool {
        self.snapshots
    }

    pub(crate) fn quiet(self) -> u64 {
        self.quiet
    }

    pub(crate) fn drain(self) -> u64 {
        self.drain
    }
}

/// Whether the admin and the janitor work in the run of `seed`: in a third of them.
pub(crate) fn takes_snapshots(seed: u64) -> bool {
    sub_seed(seed ^ 0x7a11).is_multiple_of(3)
}

pub(crate) fn snapshot_location() -> SnapshotLocation {
    SnapshotLocation {
        bucket: BucketName::try_from("snapshots".to_string()).unwrap(),
        prefix: KeyPrefix::try_from("table/".to_string()).unwrap(),
    }
}

/// The steps of taking a snapshot, in the order the admin does them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SnapStep {
    /// Extend the log so a sealed segment ends where the snapshot may start.
    Extend,
    /// Capture a replica's state at or past that position.
    Capture,
    /// Record the attempt in the chain.
    Attempt,
    /// Upload the parts and complete the object.
    Upload,
    /// Publish the snapshot in the chain.
    Publish,
}
pub(crate) const SNAP_STEPS: usize = 5;

/// One snapshot the admin is to take.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SnapSpec {
    /// The earliest time to start.
    at: u64,
    /// After finishing this step the admin does nothing for this long, as a stalled process
    /// would, so the janitor may find its work old.
    pause: Option<(SnapStep, u64)>,
    /// When the extend of the snapshot is done, a replica stalls for this long: across the
    /// seal, and across the trim of the segment it sealed.
    stall: Option<u64>,
}

/// The admin's work. It lives outside the client, so a crash does not lose what was asked.
pub(crate) struct Plan {
    at: Vec<u64>,
    done: usize,
    /// The extend asked for and not yet answered.
    round: Option<Round>,
    snaps: Vec<SnapSpec>,
    /// Snapshots that ended: published, or given up because the chain moved on.
    snaps_done: usize,
}

pub(crate) struct Round {
    after: LogletId,
    new: LogletConfig,
    call: Option<pulicat_core::CallId>,
    sent: u64,
}

impl SnapSpec {
    pub(crate) fn at(self) -> u64 {
        self.at
    }
}

impl Plan {
    pub(crate) fn new(at: Vec<u64>, snaps: Vec<SnapSpec>) -> Self {
        Self {
            at,
            done: 0,
            round: None,
            snaps,
            snaps_done: 0,
        }
    }

    pub(crate) fn done(&self) -> usize {
        self.done
    }

    pub(crate) fn snaps_done(&self) -> usize {
        self.snaps_done
    }

    pub(crate) fn finish_snap(&mut self) {
        self.snaps_done += 1;
    }

    pub(crate) fn pending_snap(&self) -> Option<SnapSpec> {
        self.snaps.get(self.snaps_done).copied()
    }

    pub(crate) fn take_stall(&mut self, idx: usize) -> Option<u64> {
        self.snaps.get_mut(idx).and_then(|s| s.stall.take())
    }

    pub(crate) fn take_pause(&mut self, idx: usize, done: SnapStep) -> Option<u64> {
        let spec = self.snaps.get_mut(idx)?;
        let (step, nanos) = spec.pause?;
        if step == done {
            spec.pause = None;
            Some(nanos)
        } else {
            None
        }
    }

    pub(crate) fn next_extend_at(&self) -> Option<u64> {
        self.at.get(self.done).copied()
    }

    pub(crate) fn has_round(&self) -> bool {
        self.round.is_some()
    }

    pub(crate) fn start_round(&mut self, after: LogletId, new: LogletConfig) {
        self.round = Some(Round {
            after,
            new,
            call: None,
            sent: 0,
        });
    }

    pub(crate) fn round_wait(
        &self,
        now: Instant,
    ) -> Option<(Option<pulicat_core::CallId>, LogletId, LogletConfig, bool)> {
        let round = self.round.as_ref()?;
        let waited = now.get().saturating_sub(round.sent);
        let due = match round.call {
            Some(_) => waited >= TIMEOUT,
            None => waited >= 20_000_000,
        };
        Some((round.call, round.after, round.new.clone(), due))
    }

    pub(crate) fn set_round_call(&mut self, call: pulicat_core::CallId, now: Instant) {
        if let Some(round) = self.round.as_mut() {
            round.call = Some(call);
            round.sent = now.get();
        }
    }

    pub(crate) fn round_after_matches(&self, after: LogletId) -> bool {
        self.round.as_ref().is_some_and(|r| r.after == after)
    }

    pub(crate) fn clear_round(&mut self) {
        self.round = None;
    }

    pub(crate) fn finish_extend(&mut self) {
        self.round = None;
        self.done += 1;
    }

    pub(crate) fn refuse_extend(&mut self, call: pulicat_core::CallId, now: Instant) {
        if let Some(r) = self.round.as_mut()
            && r.call == Some(call)
        {
            r.call = None;
            r.sent = now.get();
        }
    }

    pub(crate) fn crash_admin(&mut self) {
        if let Some(round) = self.round.as_mut() {
            round.call = None;
            round.sent = 0;
        }
    }
}

pub(crate) fn config(h: Horizon) -> SimConfig {
    SimConfig {
        max_events: 3_000_000,
        max_time: h.max,
        drop_ppm: 20_000,
        dup_ppm: 20_000,
        delay_ppm: 30_000,
        extra_delay_max: EXTRA_DELAY,
        max_delay: MAX_DELAY,
        crash_ppm: 8_000,
        down_min: 20_000_000,
        down_max: 80_000_000,
        faults_until: h.quiet,
        // A stall is often longer than the grace, so a replica can wake up to find the loglet it
        // last knew about deleted.
        stall_ppm: if h.snapshots { 1_500 } else { 0 },
        stall_min: 400_000_000,
        stall_max: 1_200_000_000,
        stall_until: h.max / 10 * 4,
        ..SimConfig::default()
    }
}

pub(crate) fn store_faults() -> StoreFaults {
    StoreFaults {
        write_unavailable_ppm: 30_000,
        write_throttled_ppm: 30_000,
        write_indeterminate_ppm: 60_000,
        read_unavailable_ppm: 20_000,
        read_throttled_ppm: 20_000,
        overwrite_ppm: 0,
    }
}

pub(crate) fn snapshot_faults() -> SnapshotFaults {
    SnapshotFaults {
        write_unavailable_ppm: 30_000,
        write_indeterminate_ppm: 60_000,
        read_unavailable_ppm: 20_000,
    }
}

/// Two snapshots, starting at increasing random times between 4% and 15% of the run. The first
/// one, in four runs of ten, pauses after an early step until the janitor may have started the wait
/// of its attempt and the grace has passed.
pub(crate) fn snapshot_plan(seed: u64, h: Horizon) -> Vec<SnapSpec> {
    if !takes_snapshots(seed) {
        return Vec::new();
    }
    let mut rng = Rng::new(sub_seed(seed ^ 0x54a9));
    let mut at: Vec<u64> = (0..2)
        .map(|_| rng.range(h.max / 100 * 4, h.max / 100 * 15))
        .collect();
    at.sort_unstable();
    let steps = [SnapStep::Capture, SnapStep::Attempt, SnapStep::Upload];
    let pause = rng.chance(400_000).then(|| {
        let step = steps[usize::try_from(rng.below(3)).unwrap_or(0)];
        (
            step,
            rng.range(
                GRACE_MS * 1_000_000 + 200_000_000,
                GRACE_MS * 1_000_000 + 350_000_000,
            ),
        )
    });
    at.into_iter()
        .enumerate()
        .map(|(i, at)| SnapSpec {
            at,
            pause: if i == 0 { pause } else { None },
            stall: rng.chance(900_000).then(|| {
                rng.range(
                    GRACE_MS * 1_000_000 + 700_000_000,
                    GRACE_MS * 1_000_000 + 1_100_000_000,
                )
            }),
        })
        .collect()
}

/// One or two extends, at increasing random times between 5% and 40% of the run.
pub(crate) fn extend_plan(seed: u64, h: Horizon) -> Vec<u64> {
    let mut rng = Rng::new(sub_seed(seed ^ 0xe47e));
    let count = 1 + rng.below(2);
    let mut at: Vec<u64> = (0..count)
        .map(|_| rng.range(h.max / 20, h.max / 10 * 4))
        .collect();
    at.sort_unstable();
    at
}
