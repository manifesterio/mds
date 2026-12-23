//! The groups this broker owns: each one's state machine in memory, driven by one task, and the
//! writes it asks for, made to the `groups` table.
#![expect(dead_code, reason = "no handler reaches the groups yet")]
use crate::env::Env;
use mds_kafka_broker_core::cluster::{Broker, LiveBrokers};
use mds_kafka_broker_core::group::{self, Answer, CommittedOffset, Described, Request};
use mds_kafka_broker_core::ids::TopicPartition;
use mds_kafka_broker_storage::groups::GroupTable;
use mds_kafka_protocol::ErrorCode;
use std::future::Future;

/// The groups this broker owns and holds in memory, one task for each. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Groups {
    table: GroupTable,
    this: Broker,
}

impl Groups {
    /// The groups, and the work behind them: each group's task, the retention pass, and the
    /// clearing of deleted groups. Dropping the future drops every group.
    pub(crate) fn new(
        table: GroupTable,
        this: Broker,
        config: group::Config,
        env: Env,
    ) -> (Self, impl Future<Output = ()> + Send + 'static) {
        let work = async move {
            drop(env);
            todo!()
        };
        (Self { table, this }, work)
    }

    /// Hands a request to the group's state machine and waits for its answer, loading the group
    /// first when this broker owns it and does not hold it.
    ///
    /// # Errors
    /// The answer of a broker that cannot take the request: it is not the owner in `live`, or it
    /// is still loading the group.
    pub async fn ask(
        &self,
        live: &LiveBrokers,
        group: &str,
        request: Request,
    ) -> Result<Answer, ErrorCode> {
        todo!()
    }

    /// The group as DescribeGroups shows it; a group that does not exist is Dead.
    ///
    /// # Errors
    /// As for [`Groups::ask`].
    pub async fn describe(&self, live: &LiveBrokers, group: &str) -> Result<Described, ErrorCode> {
        todo!()
    }

    /// The groups this broker owns: those in memory as they are now, the others as `groups` has
    /// them.
    ///
    /// # Errors
    /// The code for a broker that cannot list, such as one that has not started.
    pub async fn list(&self, live: &LiveBrokers) -> Result<Vec<(String, Described)>, ErrorCode> {
        todo!()
    }

    /// The group's committed offsets, read from pulicat: for each partition asked (or every one,
    /// for `None`), the offset, `None` when there is none, or an error for a partition with a
    /// commit in flight when `require_stable`.
    ///
    /// # Errors
    /// As for [`Groups::ask`].
    pub async fn offsets(
        &self,
        live: &LiveBrokers,
        group: &str,
        asked: Option<&[TopicPartition]>,
        require_stable: bool,
    ) -> Result<Vec<(TopicPartition, Result<Option<CommittedOffset>, ErrorCode>)>, ErrorCode> {
        todo!()
    }

    /// Drops the groups this broker no longer owns in `live`; their waiting requests are answered
    /// NOT_COORDINATOR.
    pub(crate) fn live_changed(&self, live: &LiveBrokers) {
        todo!()
    }
}
