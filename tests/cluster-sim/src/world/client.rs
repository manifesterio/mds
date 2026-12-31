//! A scripted Kafka client: it speaks Kafka frames to the brokers, names its zone in its client
//! id (or names none), and notes every call and its answer.
use super::broker::KAFKA_PORT;
use super::record::{Recorder, now_ms};
use super::{Scripted, broker_host};
use crate::history::{
    Answer, CommitOffset, DescribedGroup, Event, FetchedOffset, Op, PartitionAnswer, TopicAnswer,
};
use mds_kafka_broker_core::ids::{NodeId, RunId};
use mds_kafka_broker_core::retention::Retention;
use mds_kafka_protocol::create_partitions_request::CreatePartitionsTopic;
use mds_kafka_protocol::create_topics_request::{CreatableTopic, CreatableTopicConfig};
use mds_kafka_protocol::delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic};
use mds_kafka_protocol::delete_topics_request::DeleteTopicState;
use mds_kafka_protocol::metadata_request::MetadataRequestTopic;
use mds_kafka_protocol::offset_commit_request::{
    OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use mds_kafka_protocol::offset_delete_request::{
    OffsetDeleteRequestPartition, OffsetDeleteRequestTopic,
};
use mds_kafka_protocol::offset_fetch_request::{OffsetFetchRequestGroup, OffsetFetchRequestTopics};
use mds_kafka_protocol::{
    ApiKey, CreatePartitionsRequest, CreateTopicsRequest, DeleteGroupsRequest,
    DeleteRecordsRequest, DeleteTopicsRequest, DescribeClusterRequest, DescribeGroupsRequest,
    FindCoordinatorRequest, Frame, Header, InitProducerIdRequest, ListGroupsRequest,
    MetadataRequest, MetadataResponse, OffsetCommitRequest, OffsetDeleteRequest,
    OffsetFetchRequest, Request,
};
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::{sleep, timeout};
use turmoil::net::TcpStream;

/// How long a client waits for a connection, and for an answer.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const ANSWER_TIMEOUT: Duration = Duration::from_secs(20);

/// Why a script does not send the calls of producers and consumers.
const OWN: &str = "producers and consumers send their own requests";

/// The timeout every request carries.
const REQUEST_TIMEOUT_MS: i32 = 30_000;

/// One client host's run through its script.
pub async fn run(index: usize, script: Vec<Scripted>, recorder: Recorder) -> turmoil::Result {
    let mut client = Client {
        connections: BTreeMap::new(),
        ids: BTreeMap::new(),
        coordinators: BTreeMap::new(),
        correlation: 0,
        recorder,
    };
    for step in script {
        let wait = step.at_ms.saturating_sub(now_ms());
        sleep(Duration::from_millis(wait)).await;
        let client_id = match &step.zone {
            Some(zone) => format!("c{index},mds_az={zone}"),
            None => format!("c{index}"),
        };
        let op = client.resolve(&step);
        let broker = client.coordinator_of(&op).unwrap_or(step.connect_to);
        // Noted before it is sent, so that a call still waiting when the run ends counts as
        // unanswered.
        let mut event = Event {
            client: index,
            broker,
            run: None,
            zone: step.zone.clone(),
            start_ms: now_ms(),
            end_ms: u64::MAX,
            op: op.clone(),
            answer: Answer::None("still waiting".to_owned()),
        };
        let at = {
            let mut records = client.recorder.lock();
            records.events.push(event.clone());
            records.events.len() - 1
        };
        let (answer, run) = client.call(broker, &client_id, &op).await;
        client.learn(&op, &answer);
        (event.answer, event.run, event.end_ms) = (answer, run, now_ms());
        client.recorder.lock().events[at] = event;
    }
    Ok(())
}

struct Client {
    connections: BTreeMap<NodeId, TcpStream>,
    /// The id this client last saw for each topic name.
    ids: BTreeMap<String, [u8; 16]>,
    /// The broker each group's coordinator was last said to be.
    coordinators: BTreeMap<String, NodeId>,
    correlation: i32,
    recorder: Recorder,
}

impl Client {
    /// The operation to send: by id when the step asks for it and the id is known.
    fn resolve(&self, step: &Scripted) -> Op {
        let known = |name: &str| self.ids.get(name).copied();
        match &step.op {
            Op::Delete { name } if step.by_id => match known(name) {
                Some(topic_id) => Op::DeleteById { topic_id },
                None => step.op.clone(),
            },
            Op::Metadata {
                topics: Some(names),
                ..
            } if step.by_id => {
                let ids: Vec<[u8; 16]> = names.iter().filter_map(|n| known(n)).collect();
                if ids.is_empty() {
                    step.op.clone()
                } else {
                    Op::MetadataById { topic_ids: ids }
                }
            }
            op => op.clone(),
        }
    }

    /// The broker a request about a group goes to, if the client was told the group's
    /// coordinator: the one its last `FindCoordinator` for the group named.
    fn coordinator_of(&self, op: &Op) -> Option<NodeId> {
        let group = match op {
            Op::OffsetCommit { group, .. }
            | Op::OffsetFetch { group, .. }
            | Op::OffsetDelete { group, .. } => group,
            Op::DescribeGroups { groups } | Op::DeleteGroups { groups } => groups.first()?,
            _ => return None,
        };
        self.coordinators.get(group).copied()
    }

    fn learn(&mut self, op: &Op, answer: &Answer) {
        match (op, answer) {
            (
                Op::FindCoordinator { group },
                Answer::Coordinator {
                    node,
                    error_code: 0,
                },
            ) => {
                self.coordinators.insert(group.clone(), *node);
            }
            (
                Op::Create { name, .. },
                Answer::Topic {
                    error_code: 0,
                    topic_id,
                },
            ) => {
                self.ids.insert(name.clone(), *topic_id);
            }
            (_, Answer::Metadata { topics, .. }) => {
                for topic in topics.iter().filter(|t| t.error_code == 0) {
                    self.ids.insert(topic.name.clone(), topic.topic_id);
                }
            }
            _ => {}
        }
    }

    /// Sends `op` to `broker` and returns the answer and the run that served the connection.
    async fn call(&mut self, broker: NodeId, client_id: &str, op: &Op) -> (Answer, Option<RunId>) {
        let host = broker_host(broker);
        if let Entry::Vacant(slot) = self.connections.entry(broker) {
            let connect = timeout(CONNECT_TIMEOUT, TcpStream::connect((host, KAFKA_PORT))).await;
            match connect {
                Ok(Ok(stream)) => slot.insert(stream),
                Ok(Err(error)) => return (Answer::None(format!("connect: {error}")), None),
                Err(_) => return (Answer::None("connect: timed out".to_owned()), None),
            };
        }
        let answer = self.exchange(broker, client_id, op).await;
        let local = self
            .connections
            .get(&broker)
            .and_then(|s| s.local_addr().ok());
        if matches!(answer, Answer::None(_)) {
            self.connections.remove(&broker);
            return (answer, None);
        }
        let run =
            local.and_then(|addr| self.recorder.lock().connections.get(&(host, addr)).copied());
        (answer, run)
    }

    async fn exchange(&mut self, broker: NodeId, client_id: &str, op: &Op) -> Answer {
        let answer = match op {
            Op::Create {
                name,
                partitions,
                retention,
            } => {
                let topic = CreatableTopic::default()
                    .name(name.clone())
                    .num_partitions(i32::try_from(*partitions).unwrap_or(1))
                    .replication_factor(-1)
                    .assignments(Some(Vec::new()))
                    .configs(Some(limits(*retention)));
                let request = CreateTopicsRequest::default()
                    .topics(Some(vec![topic]))
                    .timeout_ms(REQUEST_TIMEOUT_MS)
                    .validate_only(Some(false));
                self.send(broker, client_id, 7, request).await.map(|r| {
                    let first = r.topics.unwrap_or_default().into_iter().next();
                    first.map_or(Answer::None("no topic in the answer".to_owned()), |t| {
                        Answer::Topic {
                            error_code: t.error_code,
                            topic_id: t.topic_id.unwrap_or_default(),
                        }
                    })
                })
            }
            Op::Delete { .. } | Op::DeleteById { .. } => {
                let state = match op {
                    Op::Delete { name } => DeleteTopicState::default().name(Some(name.clone())),
                    Op::DeleteById { topic_id } => DeleteTopicState::default().topic_id(*topic_id),
                    _ => DeleteTopicState::default(),
                };
                let request = DeleteTopicsRequest::default()
                    .topics(Some(vec![state]))
                    .timeout_ms(REQUEST_TIMEOUT_MS);
                self.send(broker, client_id, 6, request).await.map(|r| {
                    let first = r.responses.unwrap_or_default().into_iter().next();
                    first.map_or(Answer::None("no topic in the answer".to_owned()), |t| {
                        Answer::Topic {
                            error_code: t.error_code,
                            topic_id: t.topic_id.unwrap_or_default(),
                        }
                    })
                })
            }
            Op::Grow { name, partitions } => {
                let topic = CreatePartitionsTopic::default()
                    .name(name.clone())
                    .count(i32::try_from(*partitions).unwrap_or(1));
                let request = CreatePartitionsRequest::default()
                    .topics(Some(vec![topic]))
                    .timeout_ms(REQUEST_TIMEOUT_MS)
                    .validate_only(false);
                self.send(broker, client_id, 3, request).await.map(|r| {
                    let first = r.results.unwrap_or_default().into_iter().next();
                    first.map_or(Answer::None("no topic in the answer".to_owned()), |t| {
                        Answer::Topic {
                            error_code: t.error_code,
                            topic_id: [0; 16],
                        }
                    })
                })
            }
            Op::Metadata { .. } | Op::MetadataById { .. } => {
                let request = metadata_request(op);
                self.send(broker, client_id, 12, request)
                    .await
                    .map(metadata_answer)
            }
            Op::FindCoordinator { group } => self.find_coordinator(broker, client_id, group).await,
            Op::OffsetCommit { .. } | Op::OffsetFetch { .. } | Op::DescribeGroups { .. } => {
                self.group_exchange(broker, client_id, op).await
            }
            Op::OffsetDelete { .. } | Op::ListGroups { .. } | Op::DeleteGroups { .. } => {
                self.group_removal(broker, client_id, op).await
            }
            Op::DescribeCluster => {
                let request = DescribeClusterRequest::default().endpoint_type(Some(1));
                self.send(broker, client_id, 1, request)
                    .await
                    .map(|r| Answer::Cluster {
                        brokers: r
                            .brokers
                            .unwrap_or_default()
                            .iter()
                            .map(|b| NodeId(b.broker_id))
                            .collect(),
                    })
            }
            Op::InitProducerId => self.init_producer_id(broker, client_id).await,
            Op::DeleteRecords { .. } => self.delete_records(broker, client_id, op).await,
            _ => Err(OWN.to_owned()),
        };
        answer.unwrap_or_else(Answer::None)
    }

    async fn find_coordinator(
        &mut self,
        broker: NodeId,
        client_id: &str,
        group: &str,
    ) -> Result<Answer, String> {
        let request = FindCoordinatorRequest::default()
            .key_type(Some(0))
            .coordinator_keys(Some(vec![group.to_owned()]));
        self.send(broker, client_id, 4, request).await.map(|r| {
            let first = r.coordinators.unwrap_or_default().into_iter().next();
            first.map_or(
                Answer::None("no coordinator in the answer".to_owned()),
                |c| Answer::Coordinator {
                    node: NodeId(c.node_id),
                    error_code: c.error_code,
                },
            )
        })
    }

    /// Sends a request about a group and reads its answer.
    async fn group_exchange(
        &mut self,
        broker: NodeId,
        client_id: &str,
        op: &Op,
    ) -> Result<Answer, String> {
        match op {
            Op::OffsetCommit {
                group,
                member_id,
                instance_id,
                generation,
                offsets,
            } => {
                let mut request = OffsetCommitRequest::default();
                request.group_id.clone_from(group);
                request.generation_id_or_member_epoch = Some(*generation);
                request.member_id = Some(member_id.clone());
                request.group_instance_id.clone_from(instance_id);
                request.retention_time_ms = Some(-1);
                request.topics = Some(commit_topics(offsets));
                self.send(broker, client_id, 9, request).await.map(|r| {
                    let topics = r.topics.unwrap_or_default().into_iter();
                    let parts = topics.flat_map(|t| t.partitions.unwrap_or_default());
                    Answer::GroupCodes {
                        error_code: 0,
                        codes: parts.map(|p| p.error_code).collect(),
                    }
                })
            }
            Op::OffsetFetch {
                group,
                partitions,
                require_stable,
            } => {
                let mut asked = OffsetFetchRequestGroup::default();
                asked.group_id.clone_from(group);
                asked.member_epoch = Some(-1);
                asked.topics = partitions.as_ref().map(|p| fetch_topics(p));
                let mut request = OffsetFetchRequest::default();
                request.require_stable = Some(*require_stable);
                request.groups = Some(vec![asked]);
                self.send(broker, client_id, 8, request)
                    .await
                    .map(offsets_fetched)
            }
            Op::DescribeGroups { groups } => {
                let request = DescribeGroupsRequest::default()
                    .groups(Some(groups.clone()))
                    .include_authorized_operations(Some(false));
                self.send(broker, client_id, 5, request).await.map(|r| {
                    let groups = r.groups.unwrap_or_default().into_iter();
                    Answer::Described(
                        groups
                            .map(|g| DescribedGroup {
                                group: g.group_id,
                                error_code: g.error_code,
                                state: g.group_state,
                                protocol_type: g.protocol_type,
                                protocol: g.protocol_data,
                                members: g
                                    .members
                                    .unwrap_or_default()
                                    .into_iter()
                                    .map(|m| m.member_id)
                                    .collect(),
                            })
                            .collect(),
                    )
                })
            }
            _ => Err(OWN.to_owned()),
        }
    }

    /// Sends a request that lists groups or deletes them or their offsets, and reads its answer.
    async fn group_removal(
        &mut self,
        broker: NodeId,
        client_id: &str,
        op: &Op,
    ) -> Result<Answer, String> {
        match op {
            Op::OffsetDelete { group, partitions } => {
                let mut request = OffsetDeleteRequest::default();
                request.group_id.clone_from(group);
                request.topics = Some(delete_topics(partitions));
                self.send(broker, client_id, 0, request).await.map(|r| {
                    let topics = r.topics.unwrap_or_default().into_iter();
                    let parts = topics.flat_map(|t| t.partitions.unwrap_or_default());
                    Answer::GroupCodes {
                        error_code: r.error_code,
                        codes: parts.map(|p| p.error_code).collect(),
                    }
                })
            }
            Op::ListGroups { states } => {
                let mut request = ListGroupsRequest::default();
                request.states_filter = Some(states.clone());
                self.send(broker, client_id, 4, request).await.map(|r| {
                    let groups = r.groups.unwrap_or_default().into_iter();
                    Answer::Listing {
                        error_code: r.error_code,
                        groups: groups
                            .map(|g| (g.group_id, g.group_state.unwrap_or_default()))
                            .collect(),
                    }
                })
            }
            Op::DeleteGroups { groups } => {
                let request = DeleteGroupsRequest::default().groups_names(Some(groups.clone()));
                self.send(broker, client_id, 2, request).await.map(|r| {
                    let results = r.results.unwrap_or_default().into_iter();
                    Answer::GroupCodes {
                        error_code: 0,
                        codes: results.map(|g| g.error_code).collect(),
                    }
                })
            }
            _ => Err(OWN.to_owned()),
        }
    }

    /// Deletes the records of one partition before an offset.
    async fn delete_records(
        &mut self,
        broker: NodeId,
        client_id: &str,
        op: &Op,
    ) -> Result<Answer, String> {
        let Op::DeleteRecords {
            topic,
            partition,
            offset,
        } = op
        else {
            return Err(OWN.to_owned());
        };
        let asked = DeleteRecordsPartition::default()
            .partition_index(*partition)
            .offset(*offset);
        let topic = DeleteRecordsTopic::default()
            .name(topic.clone())
            .partitions(Some(vec![asked]));
        let request = DeleteRecordsRequest::default()
            .topics(Some(vec![topic]))
            .timeout_ms(REQUEST_TIMEOUT_MS);
        let answer = self.send(broker, client_id, 2, request).await?;
        let topics = answer.topics.unwrap_or_default().into_iter();
        let mut partitions = topics.flat_map(|t| t.partitions.unwrap_or_default());
        let deleted = partitions.next().ok_or("no partition in the answer")?;
        Ok(Answer::RecordsDeleted {
            error_code: deleted.error_code,
            low_watermark: deleted.low_watermark,
        })
    }

    /// An `InitProducerId` without a transactional id.
    async fn init_producer_id(
        &mut self,
        broker: NodeId,
        client_id: &str,
    ) -> Result<Answer, String> {
        let mut request = InitProducerIdRequest::default();
        (request.producer_id, request.producer_epoch) = (Some(-1), Some(-1));
        let answer = self.send(broker, client_id, 5, request).await?;
        Ok(Answer::ProducerId {
            error_code: answer.error_code,
            producer_id: answer.producer_id,
        })
    }

    /// Writes one request frame and reads its answer frame.
    async fn send<Q: Request>(
        &mut self,
        broker: NodeId,
        client_id: &str,
        version: i16,
        request: Q,
    ) -> Result<Q::Response, String> {
        self.correlation += 1;
        let header = Header::Request {
            api_key: Q::KEY,
            api_version: version,
            correlation_id: self.correlation,
            client_id: Some(client_id.to_owned()),
        };
        let frame = Frame::request(header, request.into()).map_err(|e| format!("encode: {e}"))?;
        let stream = self
            .connections
            .get_mut(&broker)
            .ok_or_else(|| "no connection".to_owned())?;
        let exchange = async {
            stream.write_all(&frame).await?;
            let size = stream.read_i32().await?;
            let mut bytes = size.to_be_bytes().to_vec();
            bytes.resize(4 + usize::try_from(size).unwrap_or(0), 0);
            stream.read_exact(&mut bytes[4..]).await?;
            Ok::<_, std::io::Error>(bytes)
        };
        let bytes = match timeout(ANSWER_TIMEOUT, exchange).await {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(error)) => return Err(format!("connection: {error}")),
            Err(_) => return Err("timed out".to_owned()),
        };
        let answer = Frame::response_from_bytes(&bytes[..], <Q::Response as ApiKey>::KEY, version)
            .map_err(|e| format!("decode: {e}"))?;
        Q::Response::try_from(answer.body).map_err(|_| "another kind of answer".to_owned())
    }
}

/// The configs of a create that sets these limits.
fn limits(retention: Option<Retention>) -> Vec<CreatableTopicConfig> {
    let mut configs = Vec::new();
    let Some(Retention { ms, bytes }) = retention else {
        return configs;
    };
    for (name, limit) in [("retention.ms", ms), ("retention.bytes", bytes)] {
        if let Some(limit) = limit {
            let config = CreatableTopicConfig::default().name(name.to_owned());
            configs.push(config.value(Some(limit.to_string())));
        }
    }
    configs
}

/// The topics of an `OffsetCommit`: each run of offsets of one topic is one topic of the request,
/// so that the codes of the answer come in the order of the offsets.
pub(super) fn commit_topics(offsets: &[CommitOffset]) -> Vec<OffsetCommitRequestTopic> {
    let mut topics: Vec<OffsetCommitRequestTopic> = Vec::new();
    for offset in offsets {
        let mut part = OffsetCommitRequestPartition::default();
        part.partition_index = offset.partition;
        part.committed_offset = offset.offset;
        part.committed_metadata = Some(String::new());
        part.committed_leader_epoch = Some(-1);
        part.commit_timestamp = Some(-1);
        match topics.last_mut() {
            Some(last) if last.name == offset.topic => {
                last.partitions.get_or_insert_with(Vec::new).push(part);
            }
            _ => {
                let mut topic = OffsetCommitRequestTopic::default();
                topic.name.clone_from(&offset.topic);
                topic.partitions = Some(vec![part]);
                topics.push(topic);
            }
        }
    }
    topics
}

/// The partitions of an `OffsetDelete`, a topic each.
fn delete_topics(partitions: &[(String, i32)]) -> Vec<OffsetDeleteRequestTopic> {
    partitions
        .iter()
        .map(|(name, partition)| {
            let mut part = OffsetDeleteRequestPartition::default();
            part.partition_index = *partition;
            let mut topic = OffsetDeleteRequestTopic::default();
            topic.name.clone_from(name);
            topic.partitions = Some(vec![part]);
            topic
        })
        .collect()
}

/// The partitions of an `OffsetFetch`, a topic each.
pub(super) fn fetch_topics(partitions: &[(String, i32)]) -> Vec<OffsetFetchRequestTopics> {
    partitions
        .iter()
        .map(|(name, partition)| {
            let mut topic = OffsetFetchRequestTopics::default();
            topic.name.clone_from(name);
            topic.partition_indexes = Some(vec![*partition]);
            topic
        })
        .collect()
}

/// The answer of an `OffsetFetch` of one group.
pub(super) fn offsets_fetched(response: mds_kafka_protocol::OffsetFetchResponse) -> Answer {
    let group = response.groups.unwrap_or_default().into_iter().next();
    let Some(group) = group else {
        return Answer::None("no group in the answer".to_owned());
    };
    let topics = group.topics.unwrap_or_default().into_iter();
    let offsets = topics.flat_map(|topic| {
        let name = topic.name;
        let partitions = topic.partitions.unwrap_or_default().into_iter();
        partitions.map(move |p| FetchedOffset {
            topic: name.clone(),
            partition: p.partition_index,
            offset: p.committed_offset,
            error_code: p.error_code,
        })
    });
    Answer::OffsetsFetched {
        error_code: group.error_code,
        offsets: offsets.collect(),
    }
}

fn metadata_request(op: &Op) -> MetadataRequest {
    let (topics, auto) = match op {
        Op::Metadata {
            topics,
            allow_auto_create,
        } => {
            let named = topics.as_ref().map(|names| {
                names
                    .iter()
                    .map(|n| {
                        let topic = MetadataRequestTopic::default().topic_id(Some([0; 16]));
                        topic.name(Some(n.clone()))
                    })
                    .collect()
            });
            (named, *allow_auto_create)
        }
        Op::MetadataById { topic_ids } => {
            let ids = topic_ids
                .iter()
                .map(|id| MetadataRequestTopic::default().topic_id(Some(*id)))
                .collect();
            (Some(ids), false)
        }
        _ => (None, false),
    };
    MetadataRequest::default()
        .topics(topics)
        .allow_auto_topic_creation(Some(auto))
        .include_cluster_authorized_operations(Some(false))
        .include_topic_authorized_operations(Some(false))
}

fn metadata_answer(response: MetadataResponse) -> Answer {
    let topics = response.topics.unwrap_or_default().into_iter().map(|t| {
        let partitions = t
            .partitions
            .unwrap_or_default()
            .into_iter()
            .map(|p| PartitionAnswer {
                index: p.partition_index,
                broker: NodeId(p.leader_id),
            });
        TopicAnswer {
            name: t.name.unwrap_or_default(),
            topic_id: t.topic_id.unwrap_or_default(),
            error_code: t.error_code,
            partitions: partitions.collect(),
        }
    });
    Answer::Metadata {
        brokers: response
            .brokers
            .unwrap_or_default()
            .iter()
            .map(|b| NodeId(b.node_id))
            .collect(),
        controller: NodeId(response.controller_id.unwrap_or(-1)),
        topics: topics.collect(),
    }
}
