use mds_kafka_conformance::{Case, Ctx, Failure, case};
use mds_kafka_protocol::ErrorCode;

use crate::common::{
    connect,
    group::{self, Join, NEW, OLD, expect_heartbeat, ready, round},
};

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "heartbeat::codes_of_a_stable_group",
            codes_of_a_stable_group
        ),
        case!(
            "heartbeat::rebalance_in_progress_while_a_member_waits_for_the_others",
            rebalance_in_progress
        ),
    ]
}

async fn codes_of_a_stable_group(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let name = ctx.names.group("beat");
    ready(&mut client, &name).await?;
    let (generation, id) = group::stable_member(&mut client, "member", &Join::new(&name)).await?;
    let unknown_group = ctx.names.group("nosuch");
    for versions in [NEW, OLD] {
        let v = versions.heartbeat;
        for (step, who, expected) in [
            (
                "current generation",
                (name.as_str(), generation, id.as_str()),
                ErrorCode::None,
            ),
            (
                "a generation ahead",
                (name.as_str(), generation + 1, id.as_str()),
                ErrorCode::IllegalGeneration,
            ),
            (
                "a generation behind",
                (name.as_str(), generation - 1, id.as_str()),
                ErrorCode::IllegalGeneration,
            ),
            (
                "unknown member",
                (name.as_str(), generation, "nosuch-member"),
                ErrorCode::UnknownMemberId,
            ),
            (
                "unknown group",
                (unknown_group.as_str(), 1, "m"),
                ErrorCode::UnknownMemberId,
            ),
        ] {
            expect_heartbeat(&mut client, step, v, who, expected).await?;
        }
    }
    Ok(())
}

/// After a second member joins, the first one's heartbeat answers REBALANCE_IN_PROGRESS until it
/// has joined again.
async fn rebalance_in_progress(mut ctx: Ctx) -> Result<(), Failure> {
    let (mut a, mut b) = (connect(&ctx).await?, connect(&ctx).await?);
    let name = ctx.names.group("beatreb");
    ready(&mut a, &name).await?;
    let asked = Join::new(&name);
    let (_, first) = group::stable_member(&mut a, "first member", &asked).await?;
    let (joined, checked) = futures::join!(round(&mut b, "second member", &NEW, &asked), async {
        group::wait_for(&mut a, "rebalance starts", &name, ("PreparingRebalance", 2)).await?;
        for version in [NEW.heartbeat, OLD.heartbeat] {
            expect_heartbeat(
                &mut a,
                "during the rebalance",
                version,
                (&name, 1, &first),
                ErrorCode::RebalanceInProgress,
            )
            .await?;
        }
        let done = round(&mut a, "rejoin", &NEW, &asked.as_member(&first)).await?;
        expect_heartbeat(
            &mut a,
            "after the rejoin",
            NEW.heartbeat,
            (&name, done.join.generation_id, &first),
            ErrorCode::None,
        )
        .await
    });
    // A failed check leaves the other member waiting, so its error is reported first.
    checked?;
    joined.map(drop)
}
