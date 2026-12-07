use mds_kafka_conformance::{Case, Ctx, Failure, case};
use mds_kafka_protocol::ErrorCode;

use crate::common::{
    connect, expect_code, expect_eq,
    group::{self, Join, NEW, OLD, heartbeat_of, join, join_once, ready, round},
};

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "join_group::member_id_is_required_from_version_4",
            member_id_is_required
        ),
        case!(
            "join_group::second_member_bumps_the_generation",
            second_member_bumps_the_generation
        ),
        case!("join_group::bad_requests_answer_their_codes", bad_requests),
        case!(
            "join_group::static_member_restart_fences_the_old_member_id",
            static_restart
        ),
    ]
}

/// From version 4 an empty member ID is answered MEMBER_ID_REQUIRED with a new ID, and the join
/// with that ID succeeds. Before it, the first join succeeds.
async fn member_id_is_required(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for (step, version) in [("v9", NEW.join), ("v3", OLD.join)] {
        let name = ctx.names.group("join");
        ready(&mut client, &name).await?;
        let asked = Join::new(&name);
        let mut answer = join_once(&mut client, step, version, &asked).await?;
        if version >= 4 {
            expect_code(step, ErrorCode::MemberIdRequired, answer.error_code)?;
            expect_eq(step, false, answer.member_id.is_empty())?;
            let id = answer.member_id;
            answer = join_once(&mut client, step, version, &asked.as_member(&id)).await?;
        }
        expect_code(step, ErrorCode::None, answer.error_code)?;
        expect_eq(step, 1, answer.generation_id)?;
        expect_eq(step, false, answer.member_id.is_empty())?;
        expect_eq(step, answer.member_id.clone(), answer.leader.clone())?;
        expect_eq(step, Some("range".to_owned()), answer.protocol_name.clone())?;
        expect_eq(step, 1, answer.members.map_or(0, |m| m.len()))?;
    }
    Ok(())
}

/// A second member joins a stable group: the leader's heartbeat says to rejoin, and both members
/// get generation 2 with the same leader. Only the leader is told the members.
async fn second_member_bumps_the_generation(mut ctx: Ctx) -> Result<(), Failure> {
    let (mut a, mut b) = (connect(&ctx).await?, connect(&ctx).await?);
    let name = ctx.names.group("bump");
    ready(&mut a, &name).await?;
    let asked = Join::new(&name);
    let (_, first) = group::stable_member(&mut a, "first member", &asked).await?;
    let (second, rejoined) = futures::join!(round(&mut b, "second member", &NEW, &asked), async {
        group::wait_for(&mut a, "rebalance starts", &name, ("PreparingRebalance", 2)).await?;
        group::expect_heartbeat(
            &mut a,
            "heartbeat during the rebalance",
            NEW.heartbeat,
            (&name, 1, &first),
            ErrorCode::RebalanceInProgress,
        )
        .await?;
        round(&mut a, "leader rejoins", &NEW, &asked.as_member(&first)).await
    });
    let (second, rejoined) = (second?, rejoined?);
    let second_id = second.join.member_id.clone();
    for (step, done) in [("second", &second), ("leader", &rejoined)] {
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
        2,
        rejoined.join.members.map_or(0, |m| m.len()),
    )?;
    expect_eq(
        "members told to a follower",
        0,
        second.join.members.map_or(0, |m| m.len()),
    )?;
    group::wait_for(&mut a, "stable again", &name, ("Stable", 2)).await?;
    for (step, version, who, expected) in [
        (
            "leader at generation 2",
            NEW.heartbeat,
            (&name, 2, &first),
            ErrorCode::None,
        ),
        (
            "follower at generation 2",
            NEW.heartbeat,
            (&name, 2, &second_id),
            ErrorCode::None,
        ),
        (
            "leader at generation 1",
            NEW.heartbeat,
            (&name, 1, &first),
            ErrorCode::IllegalGeneration,
        ),
    ] {
        let who = (who.0.as_str(), who.1, who.2.as_str());
        group::expect_heartbeat(&mut a, step, version, who, expected).await?;
    }
    Ok(())
}

async fn bad_requests(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let name = ctx.names.group("bad");
    ready(&mut client, &name).await?;
    let asked = Join::new(&name);
    for (step, version) in [
        ("v9 unknown member", NEW.join),
        ("v3 unknown member", OLD.join),
    ] {
        let answer = join(
            &mut client,
            step,
            version,
            &asked.as_member("nosuch-member"),
        )
        .await?;
        expect_code(step, ErrorCode::UnknownMemberId, answer.error_code)?;
    }
    let mut short = asked.clone();
    short.session_ms = 100;
    let answer = join(&mut client, "session timeout of 100 ms", NEW.join, &short).await?;
    expect_code(
        "session timeout of 100 ms",
        ErrorCode::InvalidSessionTimeout,
        answer.error_code,
    )?;
    group::stable_member(&mut client, "first member", &asked).await?;
    let mut other = asked.clone();
    other.protocol_type = "other";
    let answer = join(&mut client, "another protocol type", NEW.join, &other).await?;
    expect_code(
        "another protocol type",
        ErrorCode::InconsistentGroupProtocol,
        answer.error_code,
    )
}

/// A static member that joins again with the same instance ID and no member ID gets a new member
/// ID, and the old one is fenced.
async fn static_restart(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    let name = ctx.names.group("static");
    ready(&mut client, &name).await?;
    let mut asked = Join::new(&name);
    asked.instance = Some("instance-1");
    let first = join_once(&mut client, "first join", NEW.join, &asked).await?;
    expect_code(
        "first join, no MEMBER_ID_REQUIRED",
        ErrorCode::None,
        first.error_code,
    )?;
    let again = join(&mut client, "restart", NEW.join, &asked).await?;
    expect_code("restart", ErrorCode::None, again.error_code)?;
    expect_eq("a new member id", true, again.member_id != first.member_id)?;
    let done = round(
        &mut client,
        "restart round",
        &NEW,
        &asked.as_member(&again.member_id),
    )
    .await?;
    expect_code("sync", ErrorCode::None, done.sync.error_code)?;
    for (step, id, expected) in [
        (
            "old member id",
            &first.member_id,
            ErrorCode::FencedInstanceId,
        ),
        ("new member id", &again.member_id, ErrorCode::None),
    ] {
        let generation = done.join.generation_id;
        let code = heartbeat_of(
            &mut client,
            step,
            NEW.heartbeat,
            (&name, generation, id),
            Some("instance-1"),
        )
        .await?;
        expect_code(step, expected, code)?;
    }
    Ok(())
}
