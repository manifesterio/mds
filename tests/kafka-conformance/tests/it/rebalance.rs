use mds_kafka_conformance::{Case, Client, Ctx, Failure, case};
use mds_kafka_protocol::ErrorCode;

use crate::common::{
    connect, expect_code, expect_eq,
    group::{self, Join, NEW, Round, expect_heartbeat, ready, round},
};

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "rebalance::two_members_joining_at_once_end_in_one_generation",
            two_members_at_once
        ),
        case!(
            "rebalance::a_third_member_arriving_during_a_rebalance_joins_the_same_generation",
            third_member_during_a_rebalance
        ),
        case!(
            "rebalance::a_member_that_misses_the_rebalance_timeout_is_removed",
            member_misses_the_rebalance_timeout
        ),
    ]
}

/// What a consumer does: join and sync, and join again when told a rebalance began, until the
/// group is stable with `members` members.
async fn consume(
    client: &mut Client,
    step: &'static str,
    asked: &Join<'_>,
    members: usize,
) -> Result<Round, Failure> {
    let mut id = String::new();
    for _ in 0..10 {
        let done = round(client, step, &NEW, &asked.as_member(&id)).await?;
        id.clone_from(&done.join.member_id);
        let generation = done.join.generation_id;
        let mut rejoin = done.sync.error_code == i16::from(ErrorCode::RebalanceInProgress);
        for _ in 0..50 {
            if rejoin {
                break;
            }
            let code =
                group::heartbeat(client, step, NEW.heartbeat, (asked.group, generation, &id))
                    .await?;
            rejoin = code == i16::from(ErrorCode::RebalanceInProgress);
            let described = group::describe(client, step, 5, asked.group).await?;
            if !rejoin
                && described.group_state == "Stable"
                && described.members.map_or(0, |m| m.len()) == members
            {
                expect_code(step, ErrorCode::None, done.sync.error_code)?;
                return Ok(done);
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }
    Err(Failure::new(
        step,
        "a stable group",
        "rebalancing for 10 rounds",
    ))
}

/// Both members join with no member ID at the same moment. However the broker orders them, they
/// end in one generation, with one leader that was told both members, and no join is lost.
async fn two_members_at_once(mut ctx: Ctx) -> Result<(), Failure> {
    let (mut a, mut b) = (connect(&ctx).await?, connect(&ctx).await?);
    let name = ctx.names.group("both");
    ready(&mut a, &name).await?;
    let asked = Join::new(&name);
    let (first, second) = futures::join!(
        consume(&mut a, "first", &asked, 2),
        consume(&mut b, "second", &asked, 2)
    );
    let (first, second) = (first?, second?);
    expect_eq(
        "one generation",
        first.join.generation_id,
        second.join.generation_id,
    )?;
    expect_eq(
        "one leader",
        first.join.leader.clone(),
        second.join.leader.clone(),
    )?;
    let leader = if first.join.leader == first.join.member_id {
        &first
    } else {
        &second
    };
    expect_eq(
        "the leader is a member",
        leader.join.leader.clone(),
        leader.join.member_id.clone(),
    )?;
    let mut told: Vec<String> = leader
        .join
        .members
        .iter()
        .flatten()
        .map(|m| m.member_id.clone())
        .collect();
    told.sort();
    let mut ids = vec![first.join.member_id.clone(), second.join.member_id.clone()];
    ids.sort();
    expect_eq("members told to the leader", ids, told)?;
    for (step, done) in [("first", &first), ("second", &second)] {
        expect_eq(
            step,
            done.join.member_id.clone().into_bytes(),
            done.sync.assignment.to_vec(),
        )?;
    }
    Ok(())
}

/// A joins alone; B joins and waits for A; C joins while that rebalance is open; then A joins
/// again. All three get generation 2, and A, the leader, is told all three.
async fn third_member_during_a_rebalance(mut ctx: Ctx) -> Result<(), Failure> {
    let (mut a, mut b, mut c) = (
        connect(&ctx).await?,
        connect(&ctx).await?,
        connect(&ctx).await?,
    );
    let name = ctx.names.group("third");
    ready(&mut a, &name).await?;
    let asked = Join::new(&name);
    let (_, first) = group::stable_member(&mut a, "first member", &asked).await?;
    let (second, third, leader) = futures::join!(
        round(&mut b, "second member", &NEW, &asked),
        async {
            group::wait_for(
                &mut c,
                "second member waits",
                &name,
                ("PreparingRebalance", 2),
            )
            .await?;
            round(&mut c, "third member", &NEW, &asked).await
        },
        async {
            group::wait_for(
                &mut a,
                "third member waits",
                &name,
                ("PreparingRebalance", 3),
            )
            .await?;
            expect_heartbeat(
                &mut a,
                "leader is told",
                NEW.heartbeat,
                (&name, 1, &first),
                ErrorCode::RebalanceInProgress,
            )
            .await?;
            round(&mut a, "leader rejoins", &NEW, &asked.as_member(&first)).await
        }
    );
    let (second, third, leader) = (second?, third?, leader?);
    for (step, done) in [("second", &second), ("third", &third), ("leader", &leader)] {
        expect_code(step, ErrorCode::None, done.sync.error_code)?;
        expect_eq(step, 2, done.join.generation_id)?;
        expect_eq(step, first.clone(), done.join.leader.clone())?;
        expect_eq(
            step,
            done.join.member_id.clone().into_bytes(),
            done.sync.assignment.to_vec(),
        )?;
    }
    expect_eq(
        "members told to the leader",
        3,
        leader.join.members.map_or(0, |m| m.len()),
    )?;
    group::wait_for(&mut a, "stable", &name, ("Stable", 3)).await
}

/// A and B are in the group with a rebalance timeout of 3 s. C joins, A joins again, and B stays
/// silent: after 3 s the broker removes B and completes the rebalance for A and C.
async fn member_misses_the_rebalance_timeout(mut ctx: Ctx) -> Result<(), Failure> {
    let (mut a, mut b, mut c) = (
        connect(&ctx).await?,
        connect(&ctx).await?,
        connect(&ctx).await?,
    );
    let name = ctx.names.group("timeout");
    ready(&mut a, &name).await?;
    let mut asked = Join::new(&name);
    asked.rebalance_ms = 3_000;
    let (leader, follower) = group::pair(&mut a, &mut b, &asked).await?;
    let (a_id, b_id) = (
        leader.join.member_id.clone(),
        follower.join.member_id.clone(),
    );
    let (third, again) = futures::join!(round(&mut c, "third member", &NEW, &asked), async {
        group::wait_for(
            &mut a,
            "third member waits",
            &name,
            ("PreparingRebalance", 3),
        )
        .await?;
        round(&mut a, "leader rejoins", &NEW, &asked.as_member(&a_id)).await
    });
    let (third, again) = (third?, again?);
    expect_eq("a new generation", 3, again.join.generation_id)?;
    expect_eq("the same generation", 3, third.join.generation_id)?;
    let mut told: Vec<String> = again
        .join
        .members
        .iter()
        .flatten()
        .map(|m| m.member_id.clone())
        .collect();
    told.sort();
    let mut ids = vec![a_id.clone(), third.join.member_id.clone()];
    ids.sort();
    expect_eq("the silent member is not told", ids, told)?;
    expect_heartbeat(
        &mut b,
        "the removed member",
        NEW.heartbeat,
        (&name, 2, &b_id),
        ErrorCode::UnknownMemberId,
    )
    .await?;
    group::wait_for(&mut a, "two members", &name, ("Stable", 2)).await
}
