//! Helpers for the topic-config cases. Kafka makes a changed config visible a moment after it
//! answers, so a read that expects a change asks again for up to 10 s.

use mds_kafka_conformance::{Client, Failure};
use mds_kafka_protocol::{
    AlterConfigsRequest, DescribeConfigsRequest, IncrementalAlterConfigsRequest,
    alter_configs_request::{AlterConfigsResource, AlterableConfig},
    describe_configs_request::DescribeConfigsResource,
    incremental_alter_configs_request as incremental_request,
};

use super::{make, missing, send};

/// The resource type of a topic.
const TOPIC: i8 = 2;

/// A config of a topic read with DescribeConfigs: the error code of the resource, and each
/// config's name and value. `names` asks for those configs only.
pub async fn describe(
    client: &mut Client,
    step: &'static str,
    version: i16,
    topic: &str,
    names: Option<&[&str]>,
) -> Result<(i16, Vec<(String, Option<String>)>), Failure> {
    let mut request = DescribeConfigsRequest::default();
    request.include_synonyms = Some(false);
    request.include_documentation = Some(false);
    request.resources = Some(vec![make(|r: &mut DescribeConfigsResource| {
        r.resource_type = TOPIC;
        topic.clone_into(&mut r.resource_name);
        r.configuration_keys = names.map(|n| n.iter().map(|s| (*s).to_owned()).collect());
    })]);
    let answer = send(client, step, version, request).await?;
    let result = answer
        .results
        .and_then(|r| r.into_iter().next())
        .ok_or_else(|| missing(step, "a resource result"))?;
    let configs = result
        .configs
        .into_iter()
        .flatten()
        .map(|c| (c.name, c.value))
        .collect();
    Ok((result.error_code, configs))
}

/// Reads the value of one config until it equals `expected`, or fails after 10 s.
pub async fn expect_value(
    client: &mut Client,
    step: &'static str,
    version: i16,
    topic: &str,
    (name, expected): (&str, &str),
) -> Result<(), Failure> {
    let mut last = None;
    for _ in 0..50 {
        let (_, configs) = describe(client, step, version, topic, Some(&[name])).await?;
        last = configs
            .into_iter()
            .find(|(n, _)| n == name)
            .and_then(|(_, v)| v);
        if last.as_deref() == Some(expected) {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    Err(Failure::new(
        step,
        format!("{name}={expected}"),
        format!("{name}={last:?}"),
    ))
}

/// AlterConfigs of a topic with `settings`, which replace all its configs. Returns the error code.
pub async fn alter(
    client: &mut Client,
    step: &'static str,
    version: i16,
    topic: &str,
    settings: &[(&str, &str)],
    validate_only: bool,
) -> Result<i16, Failure> {
    let configs = settings
        .iter()
        .map(|(name, value)| {
            make(|c: &mut AlterableConfig| {
                (*name).clone_into(&mut c.name);
                c.value = Some((*value).to_owned());
            })
        })
        .collect();
    let mut request = AlterConfigsRequest::default();
    request.resources = Some(vec![make(|r: &mut AlterConfigsResource| {
        r.resource_type = TOPIC;
        topic.clone_into(&mut r.resource_name);
        r.configs = Some(configs);
    })]);
    request.validate_only = validate_only;
    let answer = send(client, step, version, request).await?;
    answer
        .responses
        .and_then(|r| r.into_iter().next())
        .map(|r| r.error_code)
        .ok_or_else(|| missing(step, "a resource answer"))
}

/// The operations of IncrementalAlterConfigs.
pub const SET: i8 = 0;
pub const DELETE: i8 = 1;
pub const APPEND: i8 = 2;
pub const SUBTRACT: i8 = 3;

/// IncrementalAlterConfigs of a topic: each setting is `(name, operation, value)`.
pub async fn incremental(
    client: &mut Client,
    step: &'static str,
    version: i16,
    topic: &str,
    settings: &[(&str, i8, Option<&str>)],
    validate_only: bool,
) -> Result<i16, Failure> {
    let configs = settings
        .iter()
        .map(|(name, operation, value)| {
            make(|c: &mut incremental_request::AlterableConfig| {
                (*name).clone_into(&mut c.name);
                c.config_operation = *operation;
                c.value = value.map(str::to_owned);
            })
        })
        .collect();
    let mut request = IncrementalAlterConfigsRequest::default();
    request.resources = Some(vec![make(
        |r: &mut incremental_request::AlterConfigsResource| {
            r.resource_type = TOPIC;
            topic.clone_into(&mut r.resource_name);
            r.configs = Some(configs);
        },
    )]);
    request.validate_only = validate_only;
    let answer = send(client, step, version, request).await?;
    answer
        .responses
        .and_then(|r| r.into_iter().next())
        .map(|r| r.error_code)
        .ok_or_else(|| missing(step, "a resource answer"))
}
