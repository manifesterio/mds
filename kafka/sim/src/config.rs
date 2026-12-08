//! What a run is made of: the cluster shape, the fault rates and an optional planted bug.

/// Chance of each fault, in thousandths, at the point where it can happen.
#[derive(Clone, Debug)]
pub struct FaultRates {
    /// A broker crashes after its object upload and before its `Submit`.
    pub crash_before_submit: u32,
    /// A broker crashes after its `Submit` applied and before it answers the producers.
    pub crash_after_submit: u32,
    /// The answer to a `Submit` is lost and the broker sends it again.
    pub lost_response: u32,
    /// Of the lost answers, how many are retried only after the dedup window has moved on.
    pub late_retry: u32,
    /// Each step, a live broker's run is fenced (a heartbeat judged too old).
    pub false_fence: u32,
    /// A producer sends a batch to a broker other than the partition's usual one.
    pub off_owner: u32,
    /// A producer sends a batch again while the first send may still be running.
    pub duplicate_send: u32,
    /// Each step, the cleanup job runs.
    pub cleanup: u32,
}

impl Default for FaultRates {
    fn default() -> Self {
        Self {
            crash_before_submit: 40,
            crash_after_submit: 40,
            lost_response: 100,
            late_retry: 500,
            false_fence: 8,
            off_owner: 300,
            duplicate_send: 100,
            cleanup: 100,
        }
    }
}

/// A defect put into the model on purpose. Each one breaks exactly one rule of the commit path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlantedBug {
    /// Reserve offsets in a `Submit` of their own before the upload.
    ReserveBeforeUpload,
    /// Leave the producer state out of the commit.
    SkipProducerCheck,
    /// Answer the producers right after the upload, before the `Submit`.
    AckBeforeSubmit,
    /// Let cleanup delete an object whose run is not fenced and is not old.
    DeleteBeforeFence,
    /// Put the partition counter from a cached value instead of appending to it.
    PutCounter,
    /// Leave the fence check out of the commit.
    SkipFenceCheck,
}

/// The shape of one run.
#[derive(Clone, Debug)]
pub struct ModelConfig {
    pub brokers: usize,
    pub partitions: u32,
    pub faults: FaultRates,
    pub bug: Option<PlantedBug>,
    /// Steps of load before the run drains.
    pub steps: u32,
    /// Transactions the fake `Submit` remembers for retries.
    pub dedup_window: usize,
}

impl Default for ModelConfig {
    fn default() -> Self {
        Self {
            brokers: 3,
            partitions: 2,
            faults: FaultRates::default(),
            bug: None,
            steps: 500,
            dedup_window: 2,
        }
    }
}
