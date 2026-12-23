//! The task of one group: it feeds the group's state machine one event at a time and does what
//! the machine asks, which is to answer requests, run timers and make writes, one at a time.
//!
//! Messages are put in a task's inbox under the lock of the task map. When the machine forgets
//! the group, the task takes that lock: with nothing in its inbox it removes its entry and ends;
//! otherwise it starts over as a new task would, by loading the group, and goes on with what waits.
use super::{Groups, Tasks};
use crate::env::Env;
use mds_kafka_broker_core::cluster::Broker;
use mds_kafka_broker_core::group::{
    self, Action, Answer, Asker, Described, Event, Group, Outcome, Request, Timer, Write, WriteId,
};
use mds_kafka_broker_storage::groups::{GroupTable, Hold, WriteError, Wrote};
use mds_kafka_protocol::ErrorCode;
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::PoisonError;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, sleep_until};

/// Where a group's load is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Load {
    Loading,
    Done,
    /// The group could not be read: its task has ended.
    Failed,
}

/// Where the answer to a message goes: an error when the group could not be loaded for it.
type Replier<T> = oneshot::Sender<Result<T, ErrorCode>>;

/// What a task is sent.
#[derive(Debug)]
pub(super) enum Msg {
    Request(Request, Replier<Answer>),
    Describe(Replier<Described>),
    /// This broker stopped owning the group.
    Unowned,
}

impl Msg {
    /// Answers the message with `error`.
    fn refuse(self, error: ErrorCode) {
        match self {
            Self::Request(_, reply) => {
                let _ = reply.send(Err(error));
            }
            Self::Describe(reply) => {
                let _ = reply.send(Err(error));
            }
            Self::Unowned => {}
        }
    }
}

/// Why a task stopped serving its group.
enum Ended {
    /// The machine forgot the group.
    Forgotten,
    /// The machine forgot the group because this broker stopped owning it.
    Unowned,
    /// Nothing can send to the task any more.
    Closed,
}

/// What the task takes next.
enum Input {
    Msg(Msg),
    Event(Event),
}

/// A write on its way: the write's id, how it ended and the hold the group has after it.
type Writing = Pin<Box<dyn Future<Output = (WriteId, Outcome, Option<Hold>)> + Send>>;

pub(super) struct Driver {
    name: String,
    table: GroupTable,
    this: Broker,
    config: group::Config,
    env: Env,
    tasks: Tasks,
    id: u64,
    group: Group,
    /// What the table gave the group when it was loaded or first written; none before.
    hold: Option<Hold>,
    askers: BTreeMap<Asker, Replier<Answer>>,
    asked: u64,
    timers: BTreeMap<Timer, Instant>,
    /// The writes asked for that have not started, in order.
    queue: VecDeque<(WriteId, Write)>,
    writing: Option<Writing>,
}

impl Driver {
    pub(super) fn new(groups: &Groups, name: &str, id: u64) -> Self {
        Self {
            name: name.to_owned(),
            table: groups.table.clone(),
            this: groups.this.clone(),
            config: groups.config,
            env: groups.env.clone(),
            tasks: groups.tasks.clone(),
            id,
            group: Group::new(groups.config),
            hold: None,
            askers: BTreeMap::new(),
            asked: 0,
            timers: BTreeMap::new(),
            queue: VecDeque::new(),
            writing: None,
        }
    }

    /// Loads the group, then handles what it is sent until the machine forgets the group, and
    /// starts over while messages wait.
    pub(super) async fn run(
        mut self,
        mut inbox: mpsc::UnboundedReceiver<Msg>,
        load: watch::Sender<Load>,
    ) {
        let mut waiting = VecDeque::new();
        loop {
            if !self.load().await {
                load.send_replace(Load::Failed);
                self.settle(&mut inbox, &mut waiting, true);
                for msg in waiting {
                    msg.refuse(ErrorCode::CoordinatorNotAvailable);
                }
                return;
            }
            load.send_replace(Load::Done);
            let unowned = match self.serve(&mut inbox, &mut waiting).await {
                Ended::Forgotten => false,
                Ended::Unowned => true,
                Ended::Closed => return,
            };
            if self.settle(&mut inbox, &mut waiting, unowned) {
                for msg in waiting {
                    msg.refuse(ErrorCode::NotCoordinator);
                }
                return;
            }
            load.send_replace(Load::Loading);
            self.start_over();
        }
    }

    /// Reads the group from the table into the machine. False when it could not be read.
    async fn load(&mut self) -> bool {
        match self.table.load(&self.name, &self.this).await {
            Ok(None) => true,
            Ok(Some(loaded)) => {
                let (group, actions) = Group::loaded(self.config, loaded.record, loaded.members);
                (self.group, self.hold) = (group, Some(loaded.hold));
                self.apply(actions);
                true
            }
            Err(error) => {
                tracing::warn!(%error, group = self.name, "could not load a group");
                false
            }
        }
    }

    /// Handles the messages in `waiting`, then those of the inbox, the writes and the timers,
    /// until the machine forgets the group.
    async fn serve(
        &mut self,
        inbox: &mut mpsc::UnboundedReceiver<Msg>,
        waiting: &mut VecDeque<Msg>,
    ) -> Ended {
        loop {
            if self.writing.is_none() {
                self.start_write();
            }
            let input = if let Some(msg) = waiting.pop_front() {
                Input::Msg(msg)
            } else {
                tokio::select! {
                    msg = inbox.recv() => match msg {
                        Some(msg) => Input::Msg(msg),
                        None => return Ended::Closed,
                    },
                    (id, outcome, hold) = written(&mut self.writing) => {
                        (self.writing, self.hold) = (None, hold);
                        Input::Event(Event::Written(id, outcome))
                    }
                    timer = fired(&self.timers) => {
                        self.timers.remove(&timer);
                        Input::Event(Event::Fired(timer))
                    }
                }
            };
            let event = match input {
                Input::Event(event) => event,
                Input::Msg(Msg::Request(request, reply)) => {
                    self.asked += 1;
                    let asker = Asker(self.asked);
                    self.askers.insert(asker, reply);
                    Event::Request(asker, request)
                }
                Input::Msg(Msg::Unowned) => Event::Unowned,
                Input::Msg(Msg::Describe(reply)) => {
                    let _ = reply.send(Ok(self.group.describe()));
                    if self.group.forgettable() {
                        return Ended::Forgotten;
                    }
                    continue;
                }
            };
            let unowned = matches!(event, Event::Unowned);
            let actions = self.group.handle(self.env.wall.now_ms(), event);
            if self.apply(actions) {
                return if unowned {
                    Ended::Unowned
                } else {
                    Ended::Forgotten
                };
            }
        }
    }

    /// Takes the lock under which messages are sent and moves those in the inbox to `waiting`.
    /// Removes the task's entry, so that nothing more is sent to it, when `leave`, when nothing
    /// waits, or when this broker stopped owning the group meanwhile. True when it removed it.
    fn settle(
        &self,
        inbox: &mut mpsc::UnboundedReceiver<Msg>,
        waiting: &mut VecDeque<Msg>,
        leave: bool,
    ) -> bool {
        let mut tasks = self.tasks.lock().unwrap_or_else(PoisonError::into_inner);
        while let Ok(msg) = inbox.try_recv() {
            waiting.push_back(msg);
        }
        let unowned = waiting.iter().any(|msg| matches!(msg, Msg::Unowned));
        let ends = leave || unowned || waiting.is_empty();
        if ends && tasks.get(&self.name).is_some_and(|task| task.id == self.id) {
            tasks.remove(&self.name);
        }
        ends
    }

    /// Drops all the task knew of the group, as a task that has just started: the machine, the
    /// hold, the timers, the writes that wait or are on their way, and the requests not answered.
    fn start_over(&mut self) {
        self.group = Group::new(self.config);
        self.hold = None;
        self.askers.clear();
        self.timers.clear();
        self.queue.clear();
        self.writing = None;
    }

    /// Does what the machine asked, in order. True when it forgets the group.
    fn apply(&mut self, actions: Vec<Action>) -> bool {
        let mut forget = false;
        for action in actions {
            match action {
                Action::Answer(asker, answer) => {
                    if let Some(reply) = self.askers.remove(&asker) {
                        let _ = reply.send(Ok(answer));
                    }
                }
                Action::Start(timer, ms) => {
                    self.timers
                        .insert(timer, Instant::now() + Duration::from_millis(ms));
                }
                Action::Stop(timer) => {
                    self.timers.remove(&timer);
                }
                Action::Write(id, write) => self.queue.push_back((id, write)),
                Action::Forget => forget = true,
            }
        }
        forget
    }

    /// Starts the oldest write that waits.
    fn start_write(&mut self) {
        let Some((id, write)) = self.queue.pop_front() else {
            return;
        };
        let (table, this) = (self.table.clone(), self.this.clone());
        let (name, hold) = (self.name.clone(), self.hold);
        self.writing = Some(Box::pin(async move {
            let (outcome, hold) = perform(&table, &this, &name, hold, &write).await;
            (id, outcome, hold)
        }));
    }
}

impl Drop for Driver {
    /// A task that ends leaves no way to reach it.
    fn drop(&mut self) {
        let mut tasks = self.tasks.lock().unwrap_or_else(PoisonError::into_inner);
        if tasks.get(&self.name).is_some_and(|task| task.id == self.id) {
            tasks.remove(&self.name);
        }
    }
}

/// How the write that is on its way ended; never, when there is none.
async fn written(writing: &mut Option<Writing>) -> (WriteId, Outcome, Option<Hold>) {
    match writing {
        Some(writing) => writing.await,
        None => std::future::pending().await,
    }
}

/// The timer that is due first, when it is; never, when there is none.
async fn fired(timers: &BTreeMap<Timer, Instant>) -> Timer {
    let next = timers.iter().min_by_key(|(_, at)| **at);
    match next {
        Some((timer, at)) => {
            sleep_until(*at).await;
            timer.clone()
        }
        None => std::future::pending().await,
    }
}

/// Makes `write` to the group `name`: the group is given its number first if it has none. The
/// hold is what the group has afterwards.
async fn perform(
    table: &GroupTable,
    this: &Broker,
    name: &str,
    hold: Option<Hold>,
    write: &Write,
) -> (Outcome, Option<Hold>) {
    let hold = match hold {
        Some(hold) => hold,
        None => match table.create(name, this).await {
            Ok(created) if created.record.generation == 0 && !created.record.stable => created.hold,
            // Another broker made the group first.
            Ok(_) => return (Outcome::Fenced, None),
            Err(error) => {
                tracing::warn!(%error, group = name, "could not create a group");
                return (Outcome::Unavailable, None);
            }
        },
    };
    let outcome = match table.write(name, hold, write).await {
        Ok(Wrote::Committed) => Outcome::Committed,
        Ok(Wrote::Fenced) => Outcome::Fenced,
        Err(WriteError::TooLarge) => Outcome::TooLarge,
        Err(WriteError::Store(error)) => {
            tracing::warn!(%error, group = name, "a write of a group did not complete");
            Outcome::Unavailable
        }
    };
    (outcome, Some(hold))
}
