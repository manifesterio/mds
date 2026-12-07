use mds_kafka_conformance::{Case, Ctx, Failure, case};
use mds_kafka_protocol::{DeleteTopicsRequest, ErrorCode, delete_topics_request::DeleteTopicState};

use crate::common::{
    connect, create_topic, create_topic_result, create_topics_request, expect_code, metadata,
    missing, send, topic_id, topic_of,
};
use crate::until;

/// How a delete names its topic. Version 6 can use a topic ID; version 3 sends names only.
#[derive(Clone, Copy)]
enum By {
    Name,
    Id,
}

/// A delete at one version, by name or by ID, of an existing topic, and its answer.
struct Delete {
    step: &'static str,
    version: i16,
    by: By,
    expect: ErrorCode,
}

const DELETES: &[Delete] = &[
    Delete {
        step: "v6 by name",
        version: 6,
        by: By::Name,
        expect: ErrorCode::None,
    },
    Delete {
        step: "v6 by id",
        version: 6,
        by: By::Id,
        expect: ErrorCode::None,
    },
    Delete {
        step: "v3 by name",
        version: 3,
        by: By::Name,
        expect: ErrorCode::None,
    },
];

const UNKNOWN: &[Delete] = &[
    Delete {
        step: "v6 unknown name",
        version: 6,
        by: By::Name,
        expect: ErrorCode::UnknownTopicOrPartition,
    },
    Delete {
        step: "v6 unknown id",
        version: 6,
        by: By::Id,
        expect: ErrorCode::UnknownTopicId,
    },
    Delete {
        step: "v3 unknown name",
        version: 3,
        by: By::Name,
        expect: ErrorCode::UnknownTopicOrPartition,
    },
];

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "delete_topics::deletes_a_topic_by_name_or_id",
            deletes_a_topic
        ),
        case!(
            "delete_topics::unknown_topic_answers_its_code",
            unknown_topic
        ),
        case!(
            "delete_topics::metadata_with_auto_creation_recreates_under_a_new_id",
            metadata_recreates_under_a_new_id
        ),
    ]
}

/// Deletes `name` (or the topic with `id`) as `row` says and returns the error code.
async fn delete(
    client: &mut mds_kafka_conformance::Client,
    row: &Delete,
    name: &str,
    id: [u8; 16],
) -> Result<i16, Failure> {
    let mut request = DeleteTopicsRequest::default();
    request.timeout_ms = 30_000;
    request = match (row.version, row.by) {
        (3, _) => request.topic_names(Some(vec![name.to_owned()])),
        (_, By::Name) => request.topics(Some(vec![state(Some(name.to_owned()), [0; 16])])),
        (_, By::Id) => request.topics(Some(vec![state(None, id)])),
    };
    let answer = send(client, row.step, row.version, request).await?;
    answer
        .responses
        .and_then(|r| r.into_iter().next())
        .map(|r| r.error_code)
        .ok_or_else(|| missing(row.step, "a topic result"))
}

fn state(name: Option<String>, id: [u8; 16]) -> DeleteTopicState {
    let mut state = DeleteTopicState::default();
    state.name = name;
    state.topic_id = id;
    state
}

async fn deletes_a_topic(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for row in DELETES {
        let name = ctx.names.topic("delete");
        create_topic(&mut client, row.step, &name, 1).await?;
        let id = topic_id(&mut client, row.step, &name).await?;
        expect_code(
            row.step,
            row.expect,
            delete(&mut client, row, &name, id).await?,
        )?;
        until!(row.step, {
            let answer = metadata(&mut client, row.step, 12, &[&name], false).await?;
            topic_of(row.step, &answer, &name)?.error_code
                == i16::from(ErrorCode::UnknownTopicOrPartition)
        });
    }
    Ok(())
}

async fn unknown_topic(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect(&ctx).await?;
    for row in UNKNOWN {
        let name = ctx.names.topic("unknown");
        let code = delete(&mut client, row, &name, [7; 16]).await?;
        expect_code(row.step, row.expect, code)?;
    }
    Ok(())
}

async fn metadata_recreates_under_a_new_id(mut ctx: Ctx) -> Result<(), Failure> {
    let step = "recreate";
    let mut client = connect(&ctx).await?;
    let name = ctx.names.topic("recreate");
    let created = create_topic_result(
        &mut client,
        step,
        7,
        create_topics_request(&name, (1, 1), &[], false),
    )
    .await?;
    let Some(old_id) = created.topic_id else {
        return Err(missing(step, "topic_id"));
    };
    expect_code(
        step,
        ErrorCode::None,
        delete(&mut client, &DELETES[0], &name, old_id).await?,
    )?;
    // Metadata lists the deleted topic for a moment; asking with auto-creation only then
    // brings it back.
    until!(step, {
        let answer = metadata(&mut client, step, 12, &[&name], false).await?;
        topic_of(step, &answer, &name)?.error_code == i16::from(ErrorCode::UnknownTopicOrPartition)
    });
    until!(step, {
        let answer = metadata(&mut client, step, 12, &[&name], true).await?;
        let topic = topic_of(step, &answer, &name)?;
        let new_id = topic.topic_id.unwrap_or([0; 16]);
        topic.error_code == 0 && new_id != old_id && new_id != [0; 16]
    });
    Ok(())
}
