//! One plan of compaction: the done splits are finished, the jobs whose holders stopped go to
//! others, the new file records are counted, the next split is chosen, and then a closeout and a
//! seal of the lane-windows whose window has closed. All it keeps between two plans is what
//! [`Planner`] holds.
use super::{Compactor, Planner, left_in_place, millis};
use mds_kafka_broker_core::ids::{IngestSeq, NodeId, TopicNum, TopicPartition};
use mds_kafka_broker_core::lanes::{Lane, RateClass, RetentionClass, Window};
use mds_kafka_broker_storage::compaction::{
    CHANGED_LANES_AT_ONCE, Job, Jobs, LaneFile, LastJob, PartitionLane, Work,
};
use mds_kafka_broker_storage::keys;
use mds_kafka_broker_storage::kv::{Consistency, StoreError};
use mds_kafka_broker_storage::log::FileRecord;
use mds_kafka_broker_storage::values::JobState;
use std::collections::{BTreeMap, BTreeSet};
use tokio::time::Instant;

/// The most lane-windows one split touches. It is what one level-0 file can touch at most, 120
/// lanes in one window, so a split of one file is never too large; and a job that writes that many
/// objects still fits in one value of pulicat, with upload ids of 400 characters.
const LANE_WINDOWS_AT_MOST: usize = 120;

/// The retention class of each topic that exists. A slice of any other topic is of a deleted one,
/// and nothing of it is kept.
type Classes = BTreeMap<TopicNum, RetentionClass>;

/// The bytes of the records a split takes, by partition, window and the lane of the record.
type Taken = BTreeMap<(TopicPartition, Window, Option<Lane>), u64>;

/// The next split, before it is planned.
struct Split {
    work: Work,
    /// The lanes of the partitions that have none yet.
    new: Vec<PartitionLane>,
    /// The window of its last record.
    end: Window,
}

impl Compactor {
    /// One plan, on the planner: reads the watermark, the jobs and the file records after the
    /// watermark; finishes the done splits in the order of the ingest sequence, which moves the
    /// watermark, queues their level-0 files and lists their lane files; reassigns expired
    /// leases; counts each partition's bytes, which sets its rate class; plans the next split
    /// with the lanes that are new or change; and then plans on the windows that have closed.
    ///
    /// # Errors
    /// A call to pulicat failed.
    pub async fn plan(&self, planner: &mut Planner) -> Result<(), StoreError> {
        let mut jobs = self.tools.compaction.jobs().await?;
        let newest = Consistency::Linearizable;
        let records = self.tools.logs.records_after(jobs.watermark, newest);
        let records = records.await?;
        // Read after the records, so that a slice of a topic not listed is of a deleted one.
        let (mut classes, mut partitions) = (Classes::new(), Vec::new());
        for topic in self.tools.catalog.all().await? {
            classes.insert(topic.num, RetentionClass::of(&topic.configs));
            partitions.extend((0..topic.partitions).map(|partition| TopicPartition {
                topic: topic.num,
                partition,
            }));
        }
        let finished = self.finish(jobs.watermark, &mut jobs.jobs, &records);
        let finished = finished.await? > jobs.watermark;
        if self.reassign(planner, &jobs.jobs).await? || finished {
            jobs = self.tools.compaction.jobs().await?;
        }
        self.report_window_ahead(jobs.window);
        self.clear_abandoned(&mut jobs.jobs).await?;
        let lanes = self.tools.compaction.lanes(&partitions).await?;
        let lanes: BTreeMap<_, _> = lanes.into_iter().map(|lane| (lane.at, lane)).collect();
        planner
            .rates
            .retain(|at, (rate, ..)| lanes.get(at).is_some_and(|had| had.lane.rate != *rate));
        self.count(planner, &jobs, &records, &lanes);
        let split = self.plan_split(planner, &jobs, &records, &classes, &lanes);
        let last = split.await?;
        // No file is left to split, and no split is open.
        let split = records
            .last()
            .is_none_or(|record| record.seq <= jobs.watermark);
        let open = |job: &Job| matches!(job.work, Work::Split { .. });
        let quiet = split && !jobs.jobs.iter().any(open);
        self.plan_closed(&jobs, last, quiet).await
    }

    /// Sets the gauge of how far the start of the watermark's window is ahead of this clock: more
    /// than 0 says that some broker's clock is, or was, ahead.
    fn report_window_ahead(&self, window: Option<Window>) {
        let knobs = &self.tools.knobs;
        let start = window.map_or(0, |window| {
            window.end_ms(knobs).saturating_sub(millis(knobs.window))
        });
        let ahead = start.saturating_sub(self.now_ms());
        let ahead = f64::from(u32::try_from(ahead).unwrap_or(u32::MAX));
        metrics::gauge!("kafka_window_ahead_ms").set(ahead);
    }

    /// The window of this planner's own clock.
    pub(super) fn own_window(&self) -> Window {
        Window::of(self.now_ms(), Window::default(), &self.tools.knobs)
    }

    /// Finishes the splits that are done, from the one that follows the watermark on, as long as
    /// there is one, and takes them out of `jobs`. Returns the watermark.
    async fn finish(
        &self,
        mut watermark: IngestSeq,
        jobs: &mut Vec<Job>,
        records: &[FileRecord],
    ) -> Result<IngestSeq, StoreError> {
        let next = |job: &Job, watermark: IngestSeq| {
            job.state == JobState::Done
                && matches!(job.work, Work::Split { first, .. } if first.0 == watermark.0 + 1)
        };
        while let Some(found) = jobs.iter().position(|job| next(job, watermark)) {
            let job = &jobs[found];
            let Work::Split {
                last,
                floor,
                ceiling,
                ..
            } = job.work
            else {
                break;
            };
            let split = records.iter();
            let split = split.filter(|record| record.seq > watermark && record.seq <= last);
            let end = split.clone().fold(floor, |window, record| {
                Window::capped(record.created_ms, window, ceiling, &self.tools.knobs)
            });
            let (left, copied): (Vec<_>, Vec<_>) =
                split.partition(|record| left_in_place(job, record.seq));
            let copied: Vec<_> = copied.iter().map(|record| record.file).collect();
            let lane_files = job.outputs.iter().filter_map(|output| {
                let (lane, window, job, number) = keys::lane_file_at(&output.name)?;
                let bytes = output.bytes;
                Some((lane, window, LaneFile { job, number, bytes }))
            });
            let lane_files: Vec<_> = lane_files.collect();
            // Not below a window written to, though a record that set it may be trimmed.
            let end = lane_files
                .iter()
                .fold(end, |end, &(_, window, _)| end.max(window));
            self.room().await;
            let due_ms = self.now_ms().saturating_add(millis(self.tools.gc_delay));
            let compaction = &self.tools.compaction;
            if !compaction
                .finish_split(job, &copied, due_ms, &lane_files, end)
                .await?
            {
                break;
            }
            let left = u64::try_from(left.len()).unwrap_or(u64::MAX);
            metrics::counter!("kafka_files_left_in_place_total").increment(left);
            watermark = last;
            jobs.remove(found);
        }
        Ok(watermark)
    }

    /// Gives each job that is not done and whose lease ended to a broker, a seal to this one: a
    /// job that was not written is replaced, and a written one is taken over. Whether there was
    /// any. A lease ends when the job's record has not changed for the lease time since this
    /// planner first saw it.
    async fn reassign(&self, planner: &mut Planner, jobs: &[Job]) -> Result<bool, StoreError> {
        let now = Instant::now();
        let open = jobs
            .iter()
            .filter(|job| matches!(job.state, JobState::Reserved | JobState::Written));
        let seen = open.map(|job| {
            let had = planner.seen.get(&job.id);
            let had = had.filter(|(version, _)| *version == job.version);
            (job.id, had.copied().unwrap_or((job.version, now)))
        });
        planner.seen = seen.collect();
        let mut any = false;
        // With each job given out counted by its new holder.
        let mut given = jobs.to_vec();
        for (n, job) in jobs.iter().enumerate() {
            let seen = planner.seen.get(&job.id);
            if seen.is_none_or(|&(_, since)| now - since <= self.tools.knobs.lease) {
                continue;
            }
            // A seal is the planner's own.
            let own = matches!(job.work, Work::Seal { .. }).then_some(self.tools.node);
            let node = own.or_else(|| self.place(&given, |_| true));
            let node = node.unwrap_or(self.tools.node);
            given[n].lease.node = node;
            self.room().await;
            let until = self.lease_until_ms();
            let compaction = &self.tools.compaction;
            if job.state == JobState::Written {
                compaction.take_over(job, node, until).await?;
            } else {
                compaction.replace(job, node, until).await?;
            }
            any = true;
        }
        Ok(any)
    }

    /// Queues the names of each job that was replaced and deletes it. Takes those jobs out of
    /// `jobs`, so that nothing after counts them.
    async fn clear_abandoned(&self, jobs: &mut Vec<Job>) -> Result<(), StoreError> {
        for job in jobs.iter().filter(|job| job.state == JobState::Abandoned) {
            self.room().await;
            let ttl = millis(self.tools.knobs.reservation_ttl);
            let due_ms = self.now_ms().saturating_add(ttl);
            self.tools.compaction.clear(job, due_ms).await?;
        }
        jobs.retain(|job| job.state != JobState::Abandoned);
        Ok(())
    }

    /// The live broker that `may` take a job and holds the fewest jobs that are not done, of
    /// several the one with the lowest node id.
    pub(super) fn place(&self, jobs: &[Job], may: impl Fn(NodeId) -> bool) -> Option<NodeId> {
        let held = |node| {
            let open = jobs
                .iter()
                .filter(|job| matches!(job.state, JobState::Reserved | JobState::Written));
            open.filter(|job| job.lease.node == node).count()
        };
        let live = self.tools.live.borrow();
        let free = live.iter().filter(|broker| may(broker.node_id));
        let least = free.min_by_key(|broker| held(broker.node_id));
        least.map(|broker| broker.node_id)
    }

    /// Adds the records not counted yet to each partition's bytes in their window. At the first
    /// record of a later window, the window that closed sets the rate classes, if it was counted
    /// from its start.
    fn count(
        &self,
        planner: &mut Planner,
        jobs: &Jobs,
        records: &[FileRecord],
        lanes: &BTreeMap<TopicPartition, PartitionLane>,
    ) {
        let (knobs, watermark) = (&self.tools.knobs, jobs.watermark);
        let ceiling = self.own_window();
        // A planner that is new, or that the watermark has passed since it last counted.
        if planner.through.0 == 0 || planner.through < watermark {
            let Some(first) = records.first() else { return };
            let floors = jobs.jobs.iter().filter_map(|job| match job.work {
                Work::Split { floor, .. } => Some(floor),
                Work::Closeout { .. } | Work::Seal { .. } => None,
            });
            let own = || Window::capped(first.created_ms, Window::default(), ceiling, knobs);
            let window = floors.chain(jobs.window).max().unwrap_or_else(own);
            *planner = Planner {
                through: watermark,
                window,
                planned: window,
                seen: std::mem::take(&mut planner.seen),
                ..Planner::default()
            };
        }
        for record in records {
            if record.seq <= planner.through {
                continue;
            }
            let window = Window::capped(record.created_ms, planner.window, ceiling, knobs);
            if window > planner.window {
                if planner.whole {
                    self.rate(planner, record.seq, lanes);
                }
                planner.counted.clear();
                (planner.whole, planner.window) = (true, window);
            }
            for slice in &record.slices {
                *planner.counted.entry(slice.at).or_default() += slice.len;
            }
            planner.through = record.seq;
        }
    }

    /// Sets the rate class of every partition that has a lane by its bytes in the window that
    /// closed. `start` is the file record that started the next one.
    fn rate(
        &self,
        planner: &mut Planner,
        start: IngestSeq,
        lanes: &BTreeMap<TopicPartition, PartitionLane>,
    ) {
        let knobs = &self.tools.knobs;
        for (&at, had) in lanes {
            let bytes = planner.counted.get(&at).copied().unwrap_or(0);
            let was = planner
                .rates
                .get(&at)
                .map_or(had.lane.rate, |&(was, ..)| was);
            let now = was.after_window(bytes, knobs);
            if now == had.lane.rate {
                planner.rates.remove(&at);
            } else {
                let rate = bytes / knobs.window.as_secs().max(1);
                planner.rates.insert(at, (now, rate, start));
            }
        }
    }

    /// Plans the split of the records that no split has yet, once it is due: the lanes of the
    /// partitions that have none, then the job and the lanes that change. Returns what the next
    /// Submit of this plan that creates a job checks.
    async fn plan_split(
        &self,
        planner: &mut Planner,
        jobs: &Jobs,
        records: &[FileRecord],
        classes: &Classes,
        lanes: &BTreeMap<TopicPartition, PartitionLane>,
    ) -> Result<LastJob, StoreError> {
        let knobs = &self.tools.knobs;
        // The first record that no split has.
        let splits = jobs.jobs.iter().filter_map(|job| match job.work {
            Work::Split { first, last, .. } => Some((job.state, first, last)),
            Work::Closeout { .. } | Work::Seal { .. } => None,
        });
        let planned_to = splits.clone().map(|(.., last)| last);
        let first = IngestSeq(planned_to.fold(jobs.watermark, Ord::max).0 + 1);
        // The lanes that change, by their topic's class or by their rate.
        let changed: BTreeMap<TopicPartition, PartitionLane> = lanes
            .values()
            .filter_map(|&had| {
                let class = *classes.get(&had.at.topic)?;
                // A split that is not done may still need the lane before this one.
                let mut open = splits
                    .clone()
                    .filter(|&(state, ..)| state != JobState::Done);
                if open.any(|(_, from, _)| from < had.since) {
                    return None;
                }
                let kept = (had.lane.rate, had.rate, first);
                let (rate_class, rate, start) = planner.rates.get(&had.at).copied().unwrap_or(kept);
                let lane = Lane::of(class, rate_class, had.at, knobs);
                let next = PartitionLane {
                    lane,
                    rate,
                    before: Some(had.lane),
                    // From the window that showed the rate, unless that is split already.
                    since: start.max(first),
                    ..had
                };
                (lane != had.lane).then_some((had.at, next))
            })
            // Only those this plan writes, so that the split is cut by the lanes it will have.
            .take(CHANGED_LANES_AT_ONCE)
            .collect();
        // The lane of a partition that has one, for a record.
        let pinned = |at: TopicPartition, seq| {
            classes.get(&at.topic)?;
            let had = changed.get(&at).or_else(|| lanes.get(&at));
            had.map(|had| had.lane_at(seq))
        };
        let placed = |at: TopicPartition, bytes| {
            let class = *classes.get(&at.topic)?;
            let rate = RateClass::of_first_slice(bytes, knobs);
            Some(Lane::of(class, rate, at, knobs))
        };
        let split = self.next_split(planner, first, jobs, records, pinned, placed);
        let Some(split) = split else {
            return Ok(jobs.last);
        };
        let new = split.new.into_iter();
        let mut written: Vec<_> = new.filter(|lane| !lanes.contains_key(&lane.at)).collect();
        written.extend(changed.into_values());
        let node = self.place(&jobs.jobs, |_| true);
        let node = node.unwrap_or(self.tools.node);
        self.room().await;
        let until = self.lease_until_ms();
        let compaction = &self.tools.compaction;
        let created = compaction.plan(jobs.last, split.work, node, until, &written);
        let Some(job) = created.await? else {
            return Ok(jobs.last);
        };
        planner.planned = split.end;
        Ok(jobs.last.after(&job))
    }

    /// The split of the first records that no split has, if one is due: the oldest of them was
    /// committed the split delay ago, or they hold as many bytes or files as a split takes. It
    /// takes no more than that, and no more than touch [`LANE_WINDOWS_AT_MOST`].
    fn next_split(
        &self,
        planner: &Planner,
        first: IngestSeq,
        jobs: &Jobs,
        records: &[FileRecord],
        pinned: impl Fn(TopicPartition, IngestSeq) -> Option<Lane>,
        placed: impl Fn(TopicPartition, u64) -> Option<Lane>,
    ) -> Option<Split> {
        let knobs = &self.tools.knobs;
        let mut floor = planner.planned.max(jobs.window.unwrap_or_default());
        for job in &jobs.jobs {
            let Work::Split {
                first,
                last,
                floor: from,
                ceiling,
            } = job.work
            else {
                continue;
            };
            let its = records.iter();
            let its = its.filter(|record| record.seq >= first && record.seq <= last);
            floor = floor.max(its.fold(from, |window, r| {
                Window::capped(r.created_ms, window, ceiling, knobs)
            }));
        }
        let rest = records.iter().position(|record| record.seq >= first)?;
        let rest = &records[rest..];
        let bytes_of = |record: &FileRecord| record.slices.iter().map(|s| s.len).sum::<u64>();
        let files = usize::try_from(knobs.split_files).unwrap_or(usize::MAX);
        // A time ahead of this clock by the split delay is due too: its clock is wrong.
        let age = self.now_ms().abs_diff(rest.first()?.created_ms);
        let due = age >= millis(knobs.split_delay)
            || rest.len() >= files
            || rest.iter().map(bytes_of).sum::<u64>() >= knobs.split_bytes;
        if !due {
            return None;
        }
        // Each partition's bytes in each window of the records taken, apart by the lane its record
        // gives, if it has one.
        let mut taken: Taken = BTreeMap::new();
        let ceiling = self.own_window();
        let (mut last, mut end, mut bytes) = (None, floor, 0);
        for record in rest.iter().take(files) {
            bytes += bytes_of(record);
            let window = Window::capped(record.created_ms, end, ceiling, knobs);
            let mut with = taken.clone();
            for slice in &record.slices {
                let lane = pinned(slice.at, record.seq);
                *with.entry((slice.at, window, lane)).or_default() += slice.len;
            }
            let totals = totals(&with);
            let touched: BTreeSet<_> = with
                .keys()
                .filter_map(|&(at, window, lane)| {
                    Some((lane.or_else(|| placed(at, totals[&at]))?, window))
                })
                .collect();
            let full = bytes > knobs.split_bytes || touched.len() > LANE_WINDOWS_AT_MOST;
            if full && last.is_some() {
                break;
            }
            (taken, last, end) = (with, Some(record.seq), window);
        }
        let seconds = knobs.split_delay.as_secs().max(1);
        let new = totals(&taken).into_iter().filter_map(|(at, bytes)| {
            let lane = placed(at, bytes)?;
            let rate = bytes / seconds;
            let version = None;
            Some(PartitionLane {
                at,
                lane,
                rate,
                before: None,
                since: IngestSeq(0),
                version,
            })
        });
        Some(Split {
            work: Work::Split {
                // Records trimmed since are still its own, so that it follows the watermark.
                first,
                last: last?,
                floor,
                ceiling,
            },
            new: new.collect(),
            end,
        })
    }
}

/// Each partition's bytes over the windows.
fn totals(taken: &Taken) -> BTreeMap<TopicPartition, u64> {
    let mut totals = BTreeMap::new();
    for (&(at, ..), &bytes) in taken {
        *totals.entry(at).or_default() += bytes;
    }
    totals
}
