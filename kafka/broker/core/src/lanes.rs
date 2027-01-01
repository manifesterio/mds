//! Where compaction puts a partition's data: its retention class, its rate class, its lane and
//! the window of a commit. Pure.
use crate::cluster::hash;
use crate::configs::ConfigOverrides;
use crate::ids::TopicPartition;
use crate::retention::Retention;
use std::fmt;
use std::str::FromStr;
use std::time::Duration;

/// How long a topic's data lives, as compaction groups it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RetentionClass {
    /// A delete policy and `retention.ms` of up to 1 day.
    A,
    /// A delete policy and `retention.ms` of up to 7 days.
    B,
    /// A delete policy and a longer `retention.ms`, or no time limit with a size limit.
    C,
    /// A delete policy that never expires anything.
    N,
    /// Only compacted.
    K,
}

impl RetentionClass {
    /// The class of a topic with these overrides, over Kafka 3.9.1's defaults.
    pub fn of(overrides: &ConfigOverrides) -> Self {
        const DAY_MS: u64 = 24 * 60 * 60 * 1000;
        let Some(retention) = Retention::of(overrides) else {
            let compacted = overrides.value("cleanup.policy").contains("compact");
            return if compacted { Self::K } else { Self::N };
        };
        match (retention.ms, retention.bytes) {
            (Some(ms), _) if ms <= DAY_MS => Self::A,
            (Some(ms), _) if ms <= 7 * DAY_MS => Self::B,
            (None, None) => Self::N,
            _ => Self::C,
        }
    }
}

/// How fast a partition is written, as compaction groups it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RateClass {
    Fast,
    Slow,
}

impl RateClass {
    /// For a partition with no lane yet: by its bytes in the first split that holds it.
    pub fn of_first_slice(slice_bytes: u64, knobs: &Knobs) -> Self {
        if slice_bytes >= knobs.fast_slice_bytes {
            Self::Fast
        } else {
            Self::Slow
        }
    }

    /// At a window's start: by the partition's bytes in the window that just closed.
    #[must_use]
    pub fn after_window(self, window_bytes: u64, knobs: &Knobs) -> Self {
        let splits = knobs.window.as_millis() / knobs.split_delay.as_millis().max(1);
        let bound = u128::from(knobs.fast_slice_bytes) * splits;
        let bytes = u128::from(window_bytes);
        match self {
            Self::Slow if bytes >= bound => Self::Fast,
            Self::Fast if bytes < bound / 2 => Self::Slow,
            was => was,
        }
    }
}

/// A fixed group of partitions of one retention class and one rate class. Its name is the class
/// letter, `f` or `s`, and its number: `bf9`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Lane {
    pub class: RetentionClass,
    pub rate: RateClass,
    pub number: u8,
}

impl Lane {
    /// The lane of a partition: its number is the jump hash of the partition over the lanes of
    /// its classes.
    pub fn of(class: RetentionClass, rate: RateClass, at: TopicPartition, knobs: &Knobs) -> Self {
        let lanes = match rate {
            RateClass::Fast => knobs.fast_lanes,
            RateClass::Slow => knobs.slow_lanes,
        };
        let partition = at.partition.to_be_bytes();
        let key = hash(at.topic.0.to_be_bytes().into_iter().chain(partition));
        let number = jump_hash(key, lanes);
        Self {
            class,
            rate,
            number,
        }
    }
}

impl fmt::Display for Lane {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let class = match self.class {
            RetentionClass::A => 'a',
            RetentionClass::B => 'b',
            RetentionClass::C => 'c',
            RetentionClass::N => 'n',
            RetentionClass::K => 'k',
        };
        let rate = match self.rate {
            RateClass::Fast => 'f',
            RateClass::Slow => 's',
        };
        write!(f, "{class}{rate}{}", self.number)
    }
}

impl FromStr for Lane {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        let lane = || {
            let mut letters = name.chars();
            let class = match letters.next()? {
                'a' => RetentionClass::A,
                'b' => RetentionClass::B,
                'c' => RetentionClass::C,
                'n' => RetentionClass::N,
                'k' => RetentionClass::K,
                _ => return None,
            };
            let rate = match letters.next()? {
                'f' => RateClass::Fast,
                's' => RateClass::Slow,
                _ => return None,
            };
            let number = letters.as_str().parse().ok()?;
            let lane = Lane {
                class,
                rate,
                number,
            };
            // A number written any other way, as `09`, is not a lane's name.
            (lane.to_string() == name).then_some(lane)
        };
        lane().ok_or_else(|| format!("{name:?} is not the name of a lane"))
    }
}

/// Lamping and Veach's jump consistent hash of `key` over `buckets`, in whole numbers: a bucket
/// more moves only the keys that go into it.
fn jump_hash(mut key: u64, buckets: u8) -> u8 {
    let (mut bucket, mut next) = (0_u8, 0_u64);
    while next < u64::from(buckets) {
        bucket = u8::try_from(next).unwrap_or(u8::MAX);
        key = key.wrapping_mul(2_862_933_555_777_941_757).wrapping_add(1);
        next = ((u64::from(bucket) + 1) << 31) / ((key >> 33) + 1);
    }
    bucket
}

/// A commit-time period of a lane's files. A file's window is that of the newest commit time up
/// to it in the ingest sequence, so windows never go back when the clocks of brokers differ.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Window(pub u64);

impl Window {
    /// The window of a file committed at `created_ms`, after a file of window `last`.
    pub fn of(created_ms: u64, last: Window, knobs: &Knobs) -> Self {
        let window = u128::from(created_ms) / knobs.window.as_millis().max(1);
        last.max(Self(u64::try_from(window).unwrap_or(u64::MAX)))
    }

    /// As [`Window::of`], but its own commit time counts no later than `ceiling`, so that one
    /// clock far ahead does not hold every later file in a window still to come.
    pub fn capped(created_ms: u64, last: Window, ceiling: Window, knobs: &Knobs) -> Self {
        let own = Self::of(created_ms, Self::default(), knobs);
        last.max(own.min(ceiling))
    }

    /// When the window ends, by the wall clock.
    pub fn end_ms(self, knobs: &Knobs) -> u64 {
        let window = u64::try_from(knobs.window.as_millis()).unwrap_or(u64::MAX);
        self.0.saturating_add(1).saturating_mul(window)
    }
}

/// A compaction job's number: given out once, never again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct JobId(pub u64);

/// The settings of compaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Knobs {
    /// How long the planner waits for more files before it plans a split.
    pub split_delay: Duration,
    /// The bytes of files at which a split is planned at once.
    pub split_bytes: u64,
    /// The most files of one split.
    pub split_files: u32,
    /// The bytes of a partition in one split from which it is fast.
    pub fast_slice_bytes: u64,
    /// The most bytes of one range, unless one batch is larger.
    pub range_bytes: u64,
    /// The fast lanes of each retention class.
    pub fast_lanes: u8,
    /// The slow lanes of each retention class.
    pub slow_lanes: u8,
    /// How long a window is.
    pub window: Duration,
    /// The most files a closeout reads.
    pub job_inputs: u32,
    /// The most bytes of one lane file that a closeout writes.
    pub file_bytes: u64,
    /// The bytes of one part of a multipart upload.
    pub part_bytes: u64,
    /// How long after a job reserved a name, and did not commit it, the object is deleted.
    pub reservation_ttl: Duration,
    /// How long a job is its holder's; the holder renews it while it works.
    pub lease: Duration,
    /// The bytes a second of a broker's NIC. Compaction may use a quarter, each direction.
    pub nic_bytes_per_sec: u64,
}

impl Default for Knobs {
    fn default() -> Self {
        Self {
            split_delay: Duration::from_secs(4),
            split_bytes: 4 * 1024 * 1024 * 1024,
            split_files: 1024,
            fast_slice_bytes: 1024 * 1024,
            range_bytes: 16 * 1024 * 1024,
            fast_lanes: 16,
            slow_lanes: 8,
            window: Duration::from_mins(5),
            job_inputs: 128,
            file_bytes: 2 * 1024 * 1024 * 1024,
            part_bytes: 64 * 1024 * 1024,
            reservation_ttl: Duration::from_mins(15),
            lease: Duration::from_secs(30),
            nic_bytes_per_sec: 3_125_000_000,
        }
    }
}
