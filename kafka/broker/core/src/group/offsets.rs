//! Committing and deleting offsets, and deleting the group.
use super::{Answer, Asker, Commit, ErrorCode, Group, Phase, TopicPartition, Waiting, Write};
use mds_kafka_protocol::consumer::CONSUMER;

impl Group {
    fn reject_commit(&mut self, asker: Asker, count: usize, error: ErrorCode) {
        self.answer(asker, Answer::Commit(vec![error; count]));
    }

    pub(super) fn commit(&mut self, asker: Asker, commit: Commit) {
        let count = commit.offsets.len();
        match self.phase {
            Phase::Absent if commit.generation < 0 => self.phase = Phase::Empty,
            Phase::Absent => return self.reject_commit(asker, count, ErrorCode::IllegalGeneration),
            Phase::Dead => {
                return self.reject_commit(asker, count, ErrorCode::CoordinatorNotAvailable);
            }
            _ => {}
        }
        let simple = commit.generation < 0 && matches!(self.phase, Phase::Empty);
        if !simple {
            let named = commit.generation >= 0
                || commit.member_id.is_some()
                || commit.instance_id.is_some();
            if !named {
                return self.reject_commit(asker, count, ErrorCode::UnknownMemberId);
            }
            let known = self.check_member(commit.member_id.as_ref(), commit.instance_id.as_ref());
            if let Err(error) = known {
                return self.reject_commit(asker, count, error);
            }
            if commit.generation != self.generation {
                return self.reject_commit(asker, count, ErrorCode::IllegalGeneration);
            }
            if matches!(self.phase, Phase::Completing { .. }) {
                return self.reject_commit(asker, count, ErrorCode::RebalanceInProgress);
            }
            if let Some(id) = &commit.member_id {
                self.start_session(id);
            }
        }
        let max = self.config.offset_metadata_max_chars;
        let mut results = Vec::with_capacity(count);
        let mut written = Vec::new();
        let mut accepted = Vec::new();
        for (index, (partition, offset)) in commit.offsets.into_iter().enumerate() {
            if offset.metadata.encode_utf16().count() > max {
                results.push(ErrorCode::OffsetMetadataTooLarge);
            } else {
                results.push(ErrorCode::None);
                written.push(index);
                accepted.push((partition, offset));
            }
        }
        if accepted.is_empty() {
            return self.answer(asker, Answer::Commit(results));
        }
        let partitions: Vec<TopicPartition> = accepted.iter().map(|(p, _)| *p).collect();
        for partition in &partitions {
            *self.committing.entry(*partition).or_default() += 1;
        }
        let waiting = Waiting::Offsets {
            asker: Some(asker),
            results,
            written,
            partitions,
        };
        self.ask_write(Write::Offsets(accepted), waiting);
    }

    /// OffsetDelete: an Empty group deletes what is named; a consumer group keeps the topics its
    /// members subscribe to (all of them when it is not known which).
    pub(super) fn delete_offsets(&mut self, asker: Asker, named: Vec<(String, TopicPartition)>) {
        let refusal = match self.phase {
            Phase::Absent | Phase::Dead => Some(ErrorCode::GroupIdNotFound),
            Phase::Empty => None,
            _ if self.protocol_type == CONSUMER => None,
            _ => Some(ErrorCode::NonEmptyGroup),
        };
        if let Some(error) = refusal {
            return self.answer(asker, Answer::DeleteOffsets(Err(error)));
        }
        let empty = matches!(self.phase, Phase::Empty);
        let mut results = Vec::with_capacity(named.len());
        let mut deleted = Vec::new();
        for (topic, partition) in named {
            let kept = !empty && self.subscribed.as_ref().is_none_or(|s| s.contains(&topic));
            if kept {
                results.push(ErrorCode::GroupSubscribedToTopic);
            } else {
                results.push(ErrorCode::None);
                deleted.push(partition);
            }
        }
        if deleted.is_empty() {
            return self.answer(asker, Answer::DeleteOffsets(Ok(results)));
        }
        let waiting = Waiting::DeleteOffsets {
            asker: Some(asker),
            results,
        };
        self.ask_write(Write::DeleteOffsets(deleted), waiting);
    }

    /// DeleteGroups: only an Empty group can be deleted. It is Dead until the write lands.
    pub(super) fn delete(&mut self, asker: Asker) {
        let error = match self.phase {
            Phase::Absent | Phase::Dead => ErrorCode::GroupIdNotFound,
            Phase::Empty => {
                self.phase = Phase::Dead;
                let waiting = Waiting::DeleteGroup { asker: Some(asker) };
                self.ask_write(Write::DeleteGroup, waiting);
                return;
            }
            _ => ErrorCode::NonEmptyGroup,
        };
        self.answer(asker, Answer::Delete(error));
    }
}
