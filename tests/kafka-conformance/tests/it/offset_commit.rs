use mds_kafka_conformance::{Case, Ctx, Failure, case};
use mds_kafka_protocol::ErrorCode;

use crate::common::{
    connect, create_topic, expect_code, expect_eq,
    group::{self, Join, NEW, commit, committed, ready, round},
};

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "offset_commit::a_commit_with_or_without_a_member_is_fetched_back",
            commit_and_fetch_back
        ),
        case!(
            "offset_commit::bad_member_generation_or_partition_answers_its_code",
            bad_requests
        ),
        case!(
            "offset_commit::a_commit_during_a_rebalance_answers_the_state_of_the_rebalance",
            commit_during_a_rebalance
        ),
    ]
}

/// A commit of a client that has no group membership uses generation -1 and no member ID.
async fn commit_and_fetch_back(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("commit");
    create_topic(&mut client, "create", &topic, 2).await?;
    for (step, version, commit_version) in [("new", 9, 9), ("old", 5, 2)] {
        let name = ctx.names.group("commit");
        ready(&mut client, &name).await?;
        let codes = commit(
            &mut client,
            step,
            commit_version,
            (&name, -1, ""),
            (&topic, &[(0, 5), (1, 7)]),
        )
        .await?;
        expect_eq(step, vec![0, 0], codes)?;
        let (code, rows) =
            committed(&mut client, step, version, (&name, &topic), Some(&[0, 1])).await?;
        expect_code(step, ErrorCode::None, code)?;
        expect_eq(step, vec![(0, 5, 0), (1, 7, 0)], rows)?;
        // A member commits at its generation, and overwrites.
        let (generation, id) = group::stable_member(&mut client, step, &Join::new(&name)).await?;
        let codes = commit(
            &mut client,
            step,
            commit_version,
            (&name, generation, &id),
            (&topic, &[(0, 9)]),
        )
        .await?;
        expect_eq(step, vec![0], codes)?;
        let (_, rows) = committed(&mut client, step, version, (&name, &topic), Some(&[0])).await?;
        expect_eq(step, vec![(0, 9, 0)], rows)?;
    }
    Ok(())
}

async fn bad_requests(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let topic = ctx.names.topic("commitbad");
    create_topic(&mut client, "create", &topic, 1).await?;
    let name = ctx.names.group("commitbad");
    ready(&mut client, &name).await?;
    let (generation, id) = group::stable_member(&mut client, "member", &Join::new(&name)).await?;
    for (step, version, who, partition, expected) in [
        (
            "unknown member",
            9,
            (generation, "nosuch-member"),
            0,
            ErrorCode::UnknownMemberId,
        ),
        (
            "unknown member, old",
            2,
            (generation, "nosuch-member"),
            0,
            ErrorCode::UnknownMemberId,
        ),
        (
            "a generation ahead",
            9,
            (generation + 1, id.as_str()),
            0,
            ErrorCode::IllegalGeneration,
        ),
        (
            "a generation ahead, old",
            2,
            (generation + 1, id.as_str()),
            0,
            ErrorCode::IllegalGeneration,
        ),
        (
            "unknown partition",
            9,
            (generation, id.as_str()),
            8,
            ErrorCode::UnknownTopicOrPartition,
        ),
        (
            "the member's own commit",
            9,
            (generation, id.as_str()),
            0,
            ErrorCode::None,
        ),
    ] {
        let codes = commit(
            &mut client,
            step,
            version,
            (&name, who.0, who.1),
            (&topic, &[(partition, 1)]),
        )
        .await?;
        expect_eq(step, vec![i16::from(expected)], codes)?;
    }
    Ok(())
}

/// A second member's join opens a rebalance. The first member commits at its old generation:
/// Kafka accepts it while the rebalance waits for joins, and answers REBALANCE_IN_PROGRESS once
/// the join round is complete and the group awaits the leader's sync, leaving the offset as it was.
async fn commit_during_a_rebalance(mut ctx: Ctx) -> Result<(), Failure> {
    let (mut a, mut b) = (connect(&ctx).await?, connect(&ctx).await?);
    let topic = ctx.names.topic("commitreb");
    create_topic(&mut a, "create", &topic, 1).await?;
    let name = ctx.names.group("commitreb");
    ready(&mut a, &name).await?;
    let asked = Join::new(&name);
    let (_, first) = group::stable_member(&mut a, "first member", &asked).await?;
    let (joined, checked) = futures::join!(round(&mut b, "second member", &NEW, &asked), async {
        group::wait_for(&mut a, "rebalance starts", &name, ("PreparingRebalance", 2)).await?;
        let codes = commit(
            &mut a,
            "open rebalance",
            9,
            (&name, 1, &first),
            (&topic, &[(0, 3)]),
        )
        .await?;
        expect_eq("open rebalance", vec![i16::from(ErrorCode::None)], codes)?;
        let done =
            group::join(&mut a, "leader rejoins", NEW.join, &asked.as_member(&first)).await?;
        expect_code("leader rejoins", ErrorCode::None, done.error_code)?;
        group::wait_for(&mut a, "awaiting sync", &name, ("CompletingRebalance", 2)).await?;
        let codes = commit(
            &mut a,
            "awaiting sync",
            9,
            (&name, done.generation_id, &first),
            (&topic, &[(0, 4)]),
        )
        .await?;
        expect_eq(
            "awaiting sync",
            vec![i16::from(ErrorCode::RebalanceInProgress)],
            codes,
        )?;
        // The leader's sync lets the other member's sync answer.
        let assignments: Vec<(String, bytes::Bytes)> = done
            .members
            .iter()
            .flatten()
            .map(|m| (m.member_id.clone(), bytes::Bytes::new()))
            .collect();
        let at = (name.as_str(), done.generation_id, first.as_str());
        let synced = group::sync(&mut a, "leader syncs", NEW.sync, at, &assignments).await?;
        expect_code("leader syncs", ErrorCode::None, synced.error_code)?;
        let (_, rows) = committed(&mut a, "after", 9, (&name, &topic), Some(&[0])).await?;
        expect_eq("the refused commit left the offset", vec![(0, 3, 0)], rows)
    });
    // A failed check leaves the other member waiting, so its error is reported first.
    checked?;
    joined.map(drop)
}
