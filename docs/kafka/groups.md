# Kafka on pulicat: the classic group protocol

How a group's owner runs the classic consumer group protocol of Kafka 3.9.1 and where it writes
to `groups`. It matches Kafka 3.9.1 exactly, except where a row says **Difference** (all listed in
[section 6](#6-differences-from-kafka-391)). Keys and calls are in [design.md](design.md#groups);
the decisions are K30 and K32–K36 in [decisions.md](decisions.md). KIP-848 groups and transactions
are out of scope.

Examples use group `payments-svc` (number 9), topic `orders` (number 17, 12 partitions), and four
consumers:

| short | member ID | client ID |
|---|---|---|
| c1 | `consumer-1-9b2e…` | `consumer-1` |
| c2 | `consumer-2-4c71…` | `consumer-2` |
| c3 | `consumer-3-e05a…` | `consumer-3` |
| c4 | `consumer-4-77d3…` | `consumer-4` |

Client settings in the examples are the Java client's defaults: `session.timeout.ms` 45 s,
`heartbeat.interval.ms` 3 s, `max.poll.interval.ms` 300 s (sent as the rebalance timeout), and
JoinGroup v9.

## 0. In one page

```mermaid
stateDiagram-v2
    [*] --> Empty
    Empty --> PreparingRebalance: a member joins
    PreparingRebalance --> CompletingRebalance: all rejoined, or a timer ends
    PreparingRebalance --> Empty: no member left (written)
    CompletingRebalance --> Stable: the leader syncs and the write lands
    CompletingRebalance --> PreparingRebalance: join, leave, expiry, failed write
    Stable --> PreparingRebalance: join, leave, expiry
    Empty --> Dead: deleted
    Stable --> Dead: this broker stops owning the group
```

Dead means this broker no longer holds the group: it was deleted, or the owner changed. From any
state the owner can also be replaced.

One rebalance, step by step. Only step 4 writes to `groups`.

| step | what happens |
|---|---|
| 1. Join phase | Members send JoinGroup. The owner parks each one until every known member has rejoined, or a timer ends. Heartbeats answer REBALANCE_IN_PROGRESS, which tells members to rejoin. |
| 2. Leader assigns | The owner picks the protocol and the leader, raises the generation in memory, and answers every JoinGroup. The leader's answer lists all members; it runs the assignor. |
| 3. Sync | Every member sends SyncGroup. The owner parks the followers' and takes the assignments from the leader's. |
| 4. The write | One `Submit` writes `g/{num}` and `gm/{num}/{gen}/…`, starting with the fence check. If it fails the group goes back to step 1. |
| 5. Stable | The write landed. The owner answers each parked SyncGroup with its assignment. |
| 6. Heartbeats | Members heartbeat; each one restarts its session timer in memory. Nothing is written. A join, a leave or an expiry starts again at step 1. |

Offset commits are the other writes. The three timers that matter most:

| timer | length | what it does |
|---|---|---|
| IJ, initial delayed join | 3 s, extended by 3 s while new members keep arriving (first generation only) | waits for more consumers before the first generation |
| DJ, delayed join | the rebalance timeout, 300 s | ends step 1 early when everyone has rejoined; at the deadline drops members that did not |
| SESS, session | the member's session timeout, 45 s | removes a member that stops heartbeating |

## 1. Terms

| term | meaning |
|---|---|
| Owner | The broker FindCoordinator names for a group (rendezvous hash, K30). It holds the group in memory and is the only writer of the group's keys. Kafka calls it the coordinator. |
| Leader | The one member the group names to run the assignor. It gets every member's subscription in its JoinGroup answer and sends the assignments in its SyncGroup. It is a consumer, not a broker. |
| Member | One consumer in a group, known by its member ID. It has a session timeout, a rebalance timeout, and a subscription. |
| Static member | A member that sends a `group.instance.id`. A restarted process with the same instance ID takes over the old member's place without a rebalance. It is not dropped when it misses a rebalance. |
| Generation | A counter of the group. It rises by one each time the join phase ends. Every request from a member carries it. The **visible generation** is the one in `g/{num}`. |
| Member ID | `{client ID}-{random UUID}`, or `{instance ID}-{random UUID}` for a static member. The owner picks it. Only the first 200 bytes of the client or instance ID go into it (K34). |
| Protocol type | The class of protocols the group speaks: `consumer`. Set by the first member to join an Empty group. Never cleared. |
| Protocol name | The assignor the group uses: `range`, `cooperative-sticky`, … Chosen by vote at the end of each join phase. |
| Fence | The key `ge/{num}`: the node and run of the owner that last loaded the group. Every group `Submit` starts with a check of it, so a replaced owner's writes abort at their first op. |
| Pending member | A member given a member ID by a MEMBER_ID_REQUIRED answer that has not yet rejoined with it. Memory only. |
| Parked request | A JoinGroup or SyncGroup the owner has not answered yet. |
| Rebalance timeout | The longest the owner waits for members to rejoin: the largest `rebalance_timeout_ms` among the members. JoinGroup v0 has none; its session timeout stands in. |

## 2. States and transitions

### 2.1 What the owner keeps

| in memory only | written to `groups` |
|---|---|
| state; the pending members; parked JoinGroups and SyncGroups; every timer; each member's last liveness; the `newMemberAdded` flag; each member's pending-sync mark; the generation the owner has handed out (it can be ahead of the visible one) | `g/{num}`: state (STABLE or EMPTY only), generation, protocol_type, protocol, leader, state_ms. `gm/{num}/{gen}/{member}`: the members of the visible generation. `go/…`: offsets, each with an optional `expire_ms`. `ge/{num}`: the fence. |

The state of a group is never written as PreparingRebalance or CompletingRebalance. A group
loaded from `groups` is Stable if `gm/{num}/{gen}/` has members, otherwise Empty. Kafka stores no
state either.

`state_ms` is the time the state of the record began. Only the Empty value matters: it starts the
offset retention clock.

### 2.2 Transitions

Timers: **IJ** initial delayed join, **DJ** delayed join, **DS** delayed sync, **SESS(m)** session
of member m, **NEW(m)** new-member join timeout, **PEND(m)** pending-member timer.
[2.3](#23-timers) says what each does. "Write" names a `Submit` defined in
[2.4](#24-the-writes).

| # | state | event | next state | timers | written to `groups` | answered to waiting requests |
|---|---|---|---|---|---|---|
| T1 | Empty | JoinGroup, member ID empty, v4+, no instance ID | Empty | PEND(m) started | none | MEMBER_ID_REQUIRED with the new ID |
| T2 | Empty | JoinGroup, member ID empty, v0–3 or static; or a pending member rejoins | PreparingRebalance | IJ started; NEW(m) started; PEND(m) stopped | none | parked |
| T3 | Empty | OffsetCommit, generation -1, no member ID | Empty | none | COMMIT (the group is created first if it has no number) | per partition |
| T4 | Empty | retention pass: no offsets left | gone | none | DELETE-GROUP | none |
| T5 | Empty | DeleteGroups | gone | none | DELETE-GROUP | NONE |
| T6 | PreparingRebalance | JoinGroup from a member (known, pending, new, or replacing a static one) | PreparingRebalance | NEW(m) for a new member; PEND(m) stopped; DJ checked | none | parked; a replaced static member's old parked join gets FENCED_INSTANCE_ID |
| T7 | PreparingRebalance | LeaveGroup; or SESS(m), NEW(m) or PEND(m) expires | PreparingRebalance | that member's timers stopped; DJ checked | none | the member's parked join gets UNKNOWN_MEMBER_ID |
| T8 | PreparingRebalance | Heartbeat from a member | PreparingRebalance | SESS(m) restarted | none | REBALANCE_IN_PROGRESS |
| T9 | PreparingRebalance | every member has rejoined and no member is pending (DJ only; IJ never ends early), or DJ or IJ expires; at least one member left | CompletingRebalance | IJ/DJ stopped; dynamic members that did not rejoin removed (their timers stopped); generation +1 in memory; SESS(m) restarted for all; NEW stopped; DS started | none | every parked JoinGroup: the leader gets the member list, the others an empty one |
| T10 | PreparingRebalance | same as T9 but no member is left | Empty | all timers of the group stopped | EMPTY-WRITE | none are waiting |
| T11 | PreparingRebalance | DJ expires, members remain, none rejoined | PreparingRebalance | a new DJ (rebalance timeout) | none | none |
| T12 | PreparingRebalance | IJ expires and a member joined since it started, time remains | PreparingRebalance | a new IJ | none | none |
| T13 | PreparingRebalance | static member replaced | PreparingRebalance | SESS(new ID) started | none | the old ID's parked join and sync get FENCED_INSTANCE_ID; the new join is parked |
| T14 | CompletingRebalance | SyncGroup from a follower | CompletingRebalance | none | none | parked |
| T15 | CompletingRebalance | SyncGroup from the leader | CompletingRebalance until the write ends | none | SYNC-WRITE | on success: every parked SyncGroup gets its assignment; see T16 |
| T16 | CompletingRebalance | SYNC-WRITE succeeded | Stable | SESS(m) restarted for each member answered; DS ends when every member has synced | none | each member's assignment; protocol type and name |
| T17 | CompletingRebalance | SYNC-WRITE failed | PreparingRebalance | DS stopped; DJ started; SESS(m) restarted for each member answered | none | every parked SyncGroup: the error from [2.5](#25-write-failures) and an empty assignment |
| T18 | CompletingRebalance | JoinGroup that changes a member's metadata, or from a new member, or replacing a static member; LeaveGroup; SESS(m) or DS expires | PreparingRebalance | DS stopped; DJ started; NEW(m) for a new member; SESS(m) restarted for each member answered | none | every parked SyncGroup: REBALANCE_IN_PROGRESS |
| T19 | CompletingRebalance | JoinGroup from a member with unchanged metadata | CompletingRebalance | none | none | now: the current generation; the member list only if it is the leader |
| T20 | CompletingRebalance | Heartbeat | CompletingRebalance | SESS(m) restarted | none | NONE |
| T21 | CompletingRebalance | OffsetCommit | CompletingRebalance | none | none | REBALANCE_IN_PROGRESS |
| T22 | Stable | Heartbeat, SyncGroup, or OffsetCommit from a member | Stable | SESS(m) restarted | COMMIT for a commit | NONE; the member's stored assignment for a SyncGroup |
| T23 | Stable | JoinGroup from the leader, or from a follower with changed metadata, or from a new member | PreparingRebalance | DJ started; NEW(m) for a new member | none | parked |
| T24 | Stable | JoinGroup from a follower with unchanged metadata | Stable | none | none | now: current generation, protocol, leader; no member list |
| T25 | Stable | LeaveGroup; or SESS(m) expires | PreparingRebalance | DJ started; the member's timers stopped | none | LeaveGroup answered NONE |
| T26 | Stable | static member replaced, protocol of the next generation unchanged | Stable | SESS(new ID) started, and restarted when the join is answered | STATIC-WRITE | the replacing join, after the write |
| T27 | Stable | static member replaced, the protocol would change | PreparingRebalance | DJ started; SESS(new ID) started | none | parked |
| T28 | Stable | DS expires: a member of the generation never sent SyncGroup | PreparingRebalance | DJ started; the members that did not sync are removed | none | none |
| T29 | any | the owner stops being the owner, or a group `Submit` aborts at op 0 | gone from this broker | every timer stopped | none | every parked JoinGroup and SyncGroup: NOT_COORDINATOR |
| T30 | none | the first request for the group on its owner | Stable or Empty | SESS(m) started for each member, with a full session | LOAD | see [2.6](#26-loading-and-unloading) |
| T31 | Stable, PreparingRebalance, CompletingRebalance | DeleteGroups | unchanged | none | none | NON_EMPTY_GROUP |

Rules behind the table:

- **A rebalance starts only from Empty, Stable or CompletingRebalance.** In PreparingRebalance,
  a join or a leave never starts a second one.
- **A group is Stable only after its write succeeds.** Between T15 and T16 the state is
  CompletingRebalance, so a commit then answers REBALANCE_IN_PROGRESS.
- **The generation number rises in memory when the join phase ends (T9, T10), before anything is
  written.** If the write fails or the owner dies, that number is spent, and the next rebalance
  takes the next one. A new owner loads the last written generation, so the same number can be
  issued again by a different rebalance (invariant I13).
- **Static members that did not rejoin stay in the group at T9.** Dynamic ones are removed.
- **The leader is kept across generations while it is a member.** If the leader did not rejoin by
  T9, the new leader is a member that did rejoin. If the leader leaves or expires, the leader
  becomes the member with the lowest member ID (**Difference** D7). The first member to join an
  Empty group is its leader; with MEMBER_ID_REQUIRED, that is the first to rejoin with its ID.
- **The protocol is chosen at T9:** each member votes for its first-listed protocol that every
  member supports; the most votes win; a tie goes to the lowest protocol name (**Difference** D7).
- **A member parked in JoinGroup or SyncGroup cannot expire** (its SESS fires and is ignored). It is
  re-armed when its join is answered (T9, T26, a STATIC-WRITE timeout) and whenever its SyncGroup
  is answered, with its assignment (T16) or with an error (T17, T18, a SYNC-WRITE timeout). A new
  member can expire while parked: NEW(m) applies (T7).

### 2.3 Timers

| timer | starts | ends early when | on expiry |
|---|---|---|---|
| **IJ** initial delayed join | an Empty group becomes PreparingRebalance | never | If a member joined since it started and time remains: start another IJ and clear the flag. Otherwise end the join phase (T9 or T10). |
| **DJ** delayed join | a non-Empty group becomes PreparingRebalance; or T11 | every member has rejoined and no member is pending; checked after every JoinGroup, leave, member removal and pending-member removal | End the join phase (T9, T10 or T11). |
| **DS** delayed sync | the join phase ends with members (T9) | every member has sent SyncGroup; or the generation changes; or the state is no longer CompletingRebalance or Stable | The members that never synced are removed and a rebalance starts (T28). Does nothing if all synced. |
| **SESS(m)** session | any liveness of m (below) | the next liveness event re-arms it | If m has had no liveness since it was armed and is not parked in a join or sync: m is removed (T7, T25). A parked member is never removed by SESS. (For a new member NEW(m) plays this role until its first join is answered.) |
| **NEW(m)** new member | a new member's join is accepted | the join is answered (the member stops being new) | Still new and silent: m is removed; its parked join gets UNKNOWN_MEMBER_ID (T7). |
| **PEND(m)** pending member | MEMBER_ID_REQUIRED answered | m joins with its ID, or leaves | m is forgotten. If the group is PreparingRebalance, DJ is checked. |

Durations:

| timer | duration |
|---|---|
| IJ | `group.initial.rebalance.delay.ms` (3 s). The first IJ has `remaining` = max(rebalance timeout − 3 s, 0). Each restart waits min(3 s, remaining) and sets remaining = max(remaining − the previous wait, 0). |
| DJ | the rebalance timeout when DJ starts (largest member `rebalance_timeout_ms`). Members that join later do not change it. |
| DS | the rebalance timeout at T9 |
| SESS(m) | m's `session_timeout_ms` |
| NEW(m) | 300 s, fixed |
| PEND(m) | the `session_timeout_ms` of the JoinGroup that got MEMBER_ID_REQUIRED |

Facts about the timers:

- **The `newMemberAdded` flag is set only for a member joining a PreparingRebalance group whose
  generation is 0.** So only a group's first generation waits for late joiners. Every later
  generation of an Empty group waits one IJ of 3 s and no more. The first member does not set the
  flag.
- **IJ never ends early.** Three consumers that join within 3 s of each other start the group at
  6 s, not 3 s: the second IJ is the extension.
- **A pending member blocks DJ's early end.** A rebalance does not finish early while a member
  who was given an ID has not rejoined with it, until PEND(m) expires.
- **SESS(m) restarts on:** Heartbeat in CompletingRebalance, PreparingRebalance and Stable;
  SyncGroup in Stable; OffsetCommit in Stable and PreparingRebalance; the member's join being
  answered at T9; the member's waiting SyncGroup being answered, with its assignment or an error;
  a static replacement, and again when the replacing join is answered; loading.
- **SESS(m) is never written.** A new owner starts every member's session afresh (T30).

### 2.4 The writes

Every group `Submit` starts with `Check ge/{num} @f`, where `f` is the version of `ge/{num}` that
the owner's own LOAD or NEW-GROUP returned (`Committed` returns the new version of every key the
transaction wrote). Writes to `g/{num}` are plain `Put`s: while its fence holds, the owner is the
only writer. `P` stands for every generation other than G that still has member keys. Values
follow [design.md](design.md#groups).

| name | `Submit` | when |
|---|---|---|
| NEW-GROUP | `Submit[Put groups = n+1 @v, Put gn/payments-svc = n+1 if absent, Put g/{n+1} = {EMPTY, generation 0, protocol_type "", …} if absent, Put ge/{n+1} = {node, run, now} if absent]` | The group's first write: its first SYNC-WRITE, or its first COMMIT. K33. It returns `f`. If only `groups @v` fails, another group took the number: read `groups` again and retry. If `gn/{name}` is the op that fails, the group exists: LOAD it. |
| SYNC-WRITE | `Submit[Check ge/9 @f, Put g/9 = {STABLE, generation G, protocol_type, protocol, leader, state_ms}, Put gm/9/G/{member} = {instance_id, client_id, host, session_ms, rebalance_ms, subscription, assignment} for each member, Delete gm/9/P/…]`: the deletes of the other generations' member keys follow the record in the same `Submit` while it fits the bounds, and in further pages, each starting with `Check ge/9 @f`, when it does not | T15. See the size bound below. |
| EMPTY-WRITE | `Submit[Check ge/9 @f, Put g/9 = {EMPTY, generation G, protocol_type kept, protocol "", leader "", state_ms = now}, Delete gm/9/P/…]`, the deletes in further pages when they do not fit, each starting with `Check ge/9 @f` | T10. |
| STATIC-WRITE | `Submit[Check ge/9 @f, Put g/9 = {STABLE, generation G (same), …, leader (the new ID if the old member was the leader)}, Delete gm/9/G/{old ID}, Put gm/9/G/{new ID}]`. The deletes name every ID the member may be stored under: the old ID, and the old ID of each earlier STATIC-WRITE of the same member that has not ended. | T26. |
| COMMIT | `Submit[Check ge/9 @f, Put go/9/17/{p} = {offset, leader_epoch, metadata, commit_ms, expire_ms}]` | An accepted OffsetCommit. `expire_ms` is set only when the request is v2–4 with `retention_time_ms` other than −1: the commit time plus `retention_time_ms`. |
| OFFSET-DELETE | `Submit[Check ge/9 @f, Delete go/9/17/{p}]` | OffsetDelete (3.11). |
| RETENTION-DELETE | `Submit[Check ge/9 @f, Delete go/9/… @(each offset's own version)]` | The retention pass (2.7). A group that is not loaded is loaded first. |
| DELETE-GROUP | `Submit[Delete ge/9 @f, Delete gn/payments-svc, Delete g/9, Put gd/9 if absent]`; a job clears `gm/9/` and `go/9/` | DeleteGroups on an Empty group; retention (T4). Deleting `ge/9` is its check: it aborts if `f` is stale. |
| LOAD | `Get gn/payments-svc`; `Get ge/9`; `Submit[Put ge/9 = {node, run, now} @v]`; only then `Get g/9` and `Scan gm/9/` (all Linearizable); then `Submit[Check ge/9 @f, Delete gm/9/…]` for member keys of any generation other than the visible one | T30. The first `Submit` returns `f`. The fence is written before the group is read, so a write of the owner before it either landed before the read or aborts: what the new owner holds is what `groups` holds. If `ge/9` is missing the group was deleted meanwhile. |

**Size bound.** One `Submit` holds at most 100 ops and its encoded log entry at most 350 KiB. A
group `Submit` is limited to 99 ops, the `Check` counting as one, **and** about 300 KiB. COMMIT
and SYNC-WRITE split into several `Submit`s at whichever limit comes first, each starting with
`Check ge/9 @f`. A SYNC-WRITE writes the `gm/9/G/…` pages first and `g/9` in the last `Submit`, which
makes the generation visible. So paging applies also to a group of fewer than 97 members whose
subscriptions and assignments are large. **A LOAD deletes the `gm/9/…` keys of every generation but
the visible one**: what an owner that was replaced mid-write left behind, so the visible generation
never lists a stranger. An owner never writes one generation number twice.

No `Submit` is made for JoinGroup, Heartbeat, LeaveGroup, SyncGroup from a follower, a session
expiry, a MEMBER_ID_REQUIRED answer, or a rebalance that is still going. Heartbeats and session
deadlines are never written.

### 2.5 Write failures

**Fenced.** A group `Submit` that aborts with `failed_op` 0 failed `Check ge/{num} @f`: another
broker wrote `ge/{num}` after this owner did. The owner unloads (T29) and answers every waiting
request NOT_COORDINATOR. The owner's own writes never abort each other: it is the only writer of
`ge/{num}`, `g/{num}`, `gm` and `go` while its fence holds. An abort at another op is not a fence
(NEW-GROUP: see 2.4).

**No answer.** A `Submit` sent again with the same `txn_id`, within pulicat's dedup window of 8,192
log positions, applies at most once, and the retry gets the real outcome. So:

- The owner retries the same `Submit`, with the same `txn_id`, through any replica, until pulicat
  answers. It makes no other write to that group while it waits: a group's writes go one at a
  time, in order, and offset commits that wait share the next `Submit` (K32).
- After `offsets.commit.timeout.ms` (5 s) with no answer, it answers the waiting requests: COMMIT
  gets REQUEST_TIMED_OUT; SYNC-WRITE and STATIC-WRITE get REBALANCE_IN_PROGRESS (Kafka's answers to
  a timed-out append).
- When the answer arrives the owner applies it. Committed means the state the write recorded is
  now visible (for a SYNC-WRITE the group may already be in a new rebalance in memory; the next
  write replaces the record; for a STATIC-WRITE the replacement is applied then). An abort at op 0
  means fenced.
- A retry past the dedup window is harmless. The owner makes no other write to the group while it
  waits, so a second application writes the same values behind the same `Check ge`. A broker that
  has lost its fence in the meantime aborts at op 0. NEW-GROUP's `if absent` ops abort the second
  time, and the owner falls back to "`gn/` exists: LOAD it".

Answers, with what Kafka answers for the same kind of failure:

| failure | SYNC-WRITE, STATIC-WRITE | COMMIT | Kafka's error |
|---|---|---|---|
| fenced (abort at op 0) | NOT_COORDINATOR | NOT_COORDINATOR | NOT_LEADER_OR_FOLLOWER |
| pulicat answers an error (unavailable, not ready) | COORDINATOR_NOT_AVAILABLE | COORDINATOR_NOT_AVAILABLE | UNKNOWN_TOPIC_OR_PARTITION, NOT_ENOUGH_REPLICAS |
| no answer within 5 s | REBALANCE_IN_PROGRESS | REQUEST_TIMED_OUT | REQUEST_TIMED_OUT |
| a value larger than the limits of K34 | UNKNOWN_SERVER_ERROR | INVALID_COMMIT_OFFSET_SIZE | MESSAGE_TOO_LARGE and kin |

What the owner does after a failed write:

| write | then |
|---|---|
| SYNC-WRITE (T17) | every parked SyncGroup gets the error; the group goes to PreparingRebalance (a new rebalance). The spent generation is not reused by this owner. |
| EMPTY-WRITE | log a warning and carry on. The group stays Empty in memory and is not at rest: the next retention pass asks for the EMPTY-WRITE again, and the group can be dropped from memory once one lands ([2.7](#27-offsets-expiry-and-deleted-topics)). If the owner dies first, the next owner loads the previous record; its members expire within a session. |
| STATIC-WRITE | on a definite failure, undo the replacement: the old member ID, protocols and timeouts return, the old ID's session is re-armed, and the join is answered with the error. If a later replacement has taken the new ID's place, nothing changes now, and that replacement's undo, if its write fails too, brings back the member as it was before this one. After a 5 s timeout, keep the old member in memory until the answer arrives. |
| COMMIT | answer the error for every partition. A definite failure is not retried; the client retries. |

### 2.6 Loading and unloading

| rule | what |
|---|---|
| O1 Ownership | Every request first checks that this broker is the rendezvous winner over its view of the live brokers. If not: NOT_COORDINATOR. FindCoordinator answers the winner. |
| O2 Load | On the first request for a group on its owner: LOAD ([2.4](#24-the-writes)): it writes `ge/{num}` over the one it read, then reads `g/{num}` and scans the members, and deletes member keys left over from other generations. If `gn/{name}` does not exist, the group does not exist: a JoinGroup with an empty member ID creates it in memory, an OffsetCommit with generation −1 creates it (NEW-GROUP at its first write), anything else answers as for an unknown group. |
| O2 Result | State Stable if the visible generation has members, else Empty. Generation, protocol type, protocol, leader and `state_ms` come from `g/{num}`. Each member has its session and rebalance timeouts, subscription and assignment from its `gm` key. Each member's SESS starts at the load time with its full `session_ms`. No pending member, parked request or flag survives. |
| O2 Fence | The `Put ge/{num} @v` of LOAD changes `ge/{num}`'s version. Every `Submit` the previous owner makes later starts with `Check ge/{num}` at the old version and aborts at op 0. This fences it. |
| O2 While loading | A request for the group waits for the load, up to 5 s, and is then handled as usual: a load is a few reads and one write. Only when the load takes longer do requests answer COORDINATOR_LOAD_IN_PROGRESS, except Heartbeat (NONE) and SyncGroup (REBALANCE_IN_PROGRESS), as Kafka does while it loads. ListGroups waits for a load too. A load that fails answers COORDINATOR_NOT_AVAILABLE, and the next request loads again. |
| O2 Capacity | If the loaded group has more members than `group.max.size`, a rebalance starts at once. |
| O2 Protocols | Each loaded member keeps only the selected protocol and its subscription. A later JoinGroup from a follower that offers more than one protocol does not match it and starts a rebalance (Kafka does the same after its own load). |
| O3 Unload | When the broker stops being the winner, or a write is fenced: stop every timer; answer every parked JoinGroup and SyncGroup NOT_COORDINATOR; drop the group from memory. Nothing is written. |
| O4 Check first | Every group `Submit` starts with `Check ge/{num} @f` (2.4). An abort at op 0 always means fenced (2.5). |
| O5 No stale writes | The only way a replaced owner changes `groups` is a group `Submit`. All of them start with `Check ge/{num}` and abort after a LOAD elsewhere (invariant I2). |

A replaced owner that has not noticed may still answer Heartbeats, DescribeGroups and ListGroups
from memory until its view of the live brokers changes ([design.md](design.md#cluster): read every 2 s, a broker is dead at 9 s). It can park
JoinGroups, but its first write is fenced.

A group that exists only in memory (a join phase not yet synced, or an Empty group never committed
to) has no number and nothing in `groups` (K33): if its owner fails, it is lost, and its members
rejoin from scratch. Kafka's default coordinator behaves the same, since it writes no record before
the first sync. The owner forgets such a group at once when it has nothing to remember: Empty,
with no pending member and no write on its way, and nothing of it in `groups` because it was not
loaded and none of its writes landed, as when its first write fails. Kafka keeps it
until its next retention pass; DescribeGroups shows `Dead` here and `Empty` there meanwhile. A
group whose members all go before its first sync is written like any other that turns Empty: its
EMPTY-WRITE is then its first write, after NEW-GROUP.

### 2.7 Offsets: expiry and deleted topics

The owner runs a retention pass every `offsets.retention.check.interval.ms` (10 min) over the
groups it owns, including groups not loaded (K35). It deletes with
RETENTION-DELETE, `Submit[Check ge/{num} @f, Delete go/… @(each offset's own version)]`, so a commit
that arrives meanwhile keeps its offset.

The pass lists `g/` and asks each group it owns, 32 at a time. A group the broker does not hold is
loaded for it, like on a first request: so a Stable group whose members are all gone has its
sessions run out and turns Empty, and an Empty group nobody talks to is still looked at. The
deletes go through the group's own queue of writes. Afterwards a group at rest (Empty, no pending
member, no write on its way, no request waiting, and its record in `groups`) is dropped from memory
again; its next request loads it. An Empty group whose last EMPTY-WRITE failed is not at rest: the
pass asks for the EMPTY-WRITE again, with the same generation and `state_ms`, and the group stays
in memory until one lands.

| group | rule | clock | deletes |
|---|---|---|---|
| Empty, protocol type set (it once had members) | all offsets, together | `state_ms` of `g/{num}` (when it turned Empty) + 7 days | every offset with no commit in flight, **including one committed after the group turned Empty** |
| no protocol type (a simple consumer; generation 0) | each offset | `commit_ms` + 7 days | that offset |
| Stable, protocol type `consumer`, subscriptions known | each offset of a topic no member subscribes to | `commit_ms` + 7 days | that offset (KIP-496) |
| PreparingRebalance, CompletingRebalance | none | | nothing |
| Stable with another protocol type, or whose subscriptions cannot be read | none | | nothing |

In each row that deletes, an offset with `expire_ms` (OffsetCommit v2–4 with `retention_time_ms`) expires when `now ≥ expire_ms`, instead of the clock in the row. Where the rules delete nothing, it is kept.

After the rules, **an Empty group with no offsets is deleted in the same pass** (DELETE-GROUP). It
does not wait 7 days. A group that never committed is gone within one pass of turning Empty. Kafka
writes no group record and no tombstone for a generation-0 group; here NEW-GROUP wrote `g/{num}`, so
DELETE-GROUP removes it.

Subscribed topics are read from the members' subscriptions (consumer protocol, selected protocol)
when the generation is made and when the group is loaded. A subscription that cannot be parsed
leaves them unknown; then no offset of a Stable group expires.

DeleteGroups and OffsetDelete delete at once, with no retention wait.

**Deleted topics.** Kafka deletes the group offsets of a deleted topic at once, for every group in
every state. **Difference** D4: here OffsetFetch skips topic numbers no longer in the catalog (G6),
and the retention pass deletes `go/{num}/{t}/…` of deleted topics in any group state, within 10
minutes. A topic recreated under the same name has a new number, so it starts without offsets, as
in Kafka.

### 2.8 Configs

All with their 3.9.1 defaults. `group.*` are broker configs of the owner.

| config | default | use |
|---|---|---|
| `group.min.session.timeout.ms` | 6000 | JoinGroup `session_timeout_ms` lower bound |
| `group.max.session.timeout.ms` | 1800000 | upper bound |
| `group.initial.rebalance.delay.ms` | 3000 | IJ |
| `group.max.size` | 2147483647 | members per group (J4, O2) |
| `offsets.retention.minutes` | 10080 (7 days) | offset expiry |
| `offsets.retention.check.interval.ms` | 600000 (10 min) | retention pass period |
| `offset.metadata.max.bytes` | 4096 | per-partition commit metadata, counted in characters (Kafka's `String.length`); see D5 |
| `offsets.commit.timeout.ms` | 5000 | how long the owner waits for an unanswered group `Submit` before answering the waiting requests ([2.5](#25-write-failures)) |
| new-member join timeout | 300000, fixed | NEW(m) |
| (client) `session.timeout.ms` / `heartbeat.interval.ms` / `max.poll.interval.ms` | 45000 / 3000 / 300000 | SESS, the heartbeat cadence, the rebalance timeout |

Not used: `offsets.commit.required.acks`, `offsets.load.buffer.size`,
`offsets.topic.*` (there is no offsets topic), `group.coordinator.*`.

## 3. Per-request rules

Each table lists the checks in the order the owner runs them. The first row that applies answers.
"All" means every state. Errors are Kafka's.

### 3.0 The prelude

Every request runs these first, in this order (Kafka: `validateGroupStatus`).

| # | check | answer |
|---|---|---|
| P1 | group ID is null; or empty, for every request except OffsetCommit, OffsetFetch, DescribeGroups and DeleteGroups; **or longer than 1,000 bytes (K34)** | INVALID_GROUP_ID |
| P2 | the owner is not ready (starting up or shutting down) | COORDINATOR_NOT_AVAILABLE |
| P3 | the group has been loading for more than 5 s (a request that arrives sooner waits for the load) | COORDINATOR_LOAD_IN_PROGRESS (Heartbeat: NONE. SyncGroup: REBALANCE_IN_PROGRESS) |
| P4 | this broker is not the owner (O1) | NOT_COORDINATOR |

### 3.1 JoinGroup v0–9

Versions: v0 has no rebalance timeout (its session timeout is used). `group_instance_id` from v5.
MEMBER_ID_REQUIRED for v4+ without an instance ID. `reason` from v8: it is logged, nothing else.
The answer carries `protocol_type` from v7. `skip_assignment` from v9. For v<7 a missing protocol
name is `""`.

| # | check | all states unless said | answer |
|---|---|---|---|
| J1 | prelude | | the error; `member_id` as sent |
| J2 | `session_timeout_ms` below min or above max | | INVALID_SESSION_TIMEOUT |
| J3 | member ID non-empty and the group does not exist | | UNKNOWN_MEMBER_ID |
| J3 | member ID empty and the group does not exist | | the group is created in memory, Empty; go on |
| J4 | too many members (table below) | | GROUP_MAX_SIZE_REACHED with member ID `""`; if the member is in the group it is removed, with no rebalance |
| J5 | the group is Dead (being deleted or unloaded) | | COORDINATOR_NOT_AVAILABLE |
| J6 | the protocol check fails: in Empty, protocol type empty or no protocols offered; in other states, a different protocol type or no offered protocol that every member supports | | INCONSISTENT_GROUP_PROTOCOL |
| J7 | member ID empty | | table 3.1a |
| J8 | member ID non-empty | | table 3.1b |
| J9 | after any join, if the group is PreparingRebalance: check whether DJ can end | | |

J4, `group.max.size`:

| state | the join is accepted when |
|---|---|
| Empty, Dead | always |
| PreparingRebalance | the member is known and already parked in a join, or fewer than max members are parked |
| CompletingRebalance, Stable | the member is known, or the group has fewer than max members |

3.1a, member ID empty:

| # | case | answer |
|---|---|---|
| a1 | static (instance ID set), ID already mapped | replace the member: [3.7](#37-static-members) |
| a2 | static, ID not mapped | new member (below) |
| a3 | dynamic, v4+ | a member ID is made; the member becomes pending; PEND started; **MEMBER_ID_REQUIRED** with that ID |
| a4 | dynamic, v0–3 | new member (below) |

A new member joins with a made-up ID, is added (the first member of a group becomes its leader),
NEW starts, and the group is prepared for a rebalance if it can be (Empty, Stable, CompletingRebalance); its
join is parked. In PreparingRebalance with generation 0, `newMemberAdded` is set.

3.1b, member ID given:

| # | check | answer |
|---|---|---|
| b1 | the ID is a pending member (it cannot have an instance ID) | add it as a new member |
| b2 | an instance ID is given and mapped to another member ID | FENCED_INSTANCE_ID |
| b3 | an instance ID is given and not mapped; or no instance ID and the member ID is not in the group | UNKNOWN_MEMBER_ID |
| b4 | the member exists: by state, below | |

3.1c, a known member by state:

| state | the member | action | answer |
|---|---|---|---|
| Empty | | | UNKNOWN_MEMBER_ID |
| PreparingRebalance | any | update the member's protocols and timeouts; park the join; DJ checked | later |
| CompletingRebalance | metadata unchanged | none | now, the current generation (leader: with the member list) |
| CompletingRebalance | metadata changed | update; rebalance (T18) | later |
| Stable | the leader | update; rebalance | later |
| Stable | follower, metadata changed | update; rebalance | later |
| Stable | follower, metadata unchanged | none | now: the current generation, protocol, leader, and an empty member list |

"Metadata unchanged" means the same protocols, in the same order, with the same bytes.

The answer when the join phase ends (T9):

| field | leader | follower |
|---|---|---|
| `generation_id`, `protocol_name`, `leader`, `member_id` | the new ones | the new ones |
| `members` | every member: ID, instance ID, subscription for the chosen protocol | empty |
| `skip_assignment` | false | false |

An error answer has `generation_id` −1, `leader` `""`, no protocol and no members.

### 3.2 SyncGroup v0–5

| # | check | states | answer |
|---|---|---|---|
| Y0 | v5: `protocol_type` or `protocol_name` is null (before every other check) | all | INCONSISTENT_GROUP_PROTOCOL |
| Y1 | prelude; COORDINATOR_LOAD_IN_PROGRESS becomes REBALANCE_IN_PROGRESS | all | the error |
| Y2 | the group does not exist | | UNKNOWN_MEMBER_ID |
| Y3 | the group is Dead | | COORDINATOR_NOT_AVAILABLE |
| Y4 | instance ID mapped to another ID | | FENCED_INSTANCE_ID |
| Y4 | instance ID not mapped, or member ID not in the group | | UNKNOWN_MEMBER_ID |
| Y5 | generation differs from the group's | | ILLEGAL_GENERATION |
| Y6 | `protocol_type` given and different (v5) | | INCONSISTENT_GROUP_PROTOCOL |
| Y7 | `protocol_name` given and different (v5) | | INCONSISTENT_GROUP_PROTOCOL |
| Y8 | | Empty | UNKNOWN_MEMBER_ID |
| Y8 | | PreparingRebalance | REBALANCE_IN_PROGRESS |
| Y8 | follower | CompletingRebalance | parked; the member leaves the pending-sync set |
| Y8 | leader | CompletingRebalance | parked; members missing from its assignments get an empty one; SYNC-WRITE; T16 or T17 |
| Y8 | any member | Stable | its stored assignment, protocol type and name; SESS restarted |

Assignments sent by a follower, or sent in Stable, are ignored. The answer carries the protocol
type and name (v5 clients check them).

### 3.3 Heartbeat v0–4

| # | check | answer |
|---|---|---|
| H1 | prelude; while loading: NONE | |
| H2 | the group does not exist | UNKNOWN_MEMBER_ID |
| H3 | the group is Dead | COORDINATOR_NOT_AVAILABLE |
| H4 | instance ID mapped to another ID | FENCED_INSTANCE_ID |
| H4 | instance ID not mapped, or member not in the group | UNKNOWN_MEMBER_ID |
| H5 | generation differs | ILLEGAL_GENERATION |
| H6 | Empty | UNKNOWN_MEMBER_ID |
| H6 | CompletingRebalance | NONE; SESS restarted |
| H6 | PreparingRebalance | REBALANCE_IN_PROGRESS; SESS restarted |
| H6 | Stable | NONE; SESS restarted |

### 3.4 LeaveGroup v0–5

v0–2 name one member. v3+ list members (`member_id`, `group_instance_id`, `reason` from v5) and
answer for each; the top-level error is NONE unless the whole request failed. For v0–2 the answer
is the one member's error.

| # | check | answer |
|---|---|---|
| L1 | prelude error | top-level error, no member results |
| L2 | the group does not exist | top-level NONE; each member UNKNOWN_MEMBER_ID |
| L3 | the group is Dead | top-level COORDINATOR_NOT_AVAILABLE |

Then for each listed member, independently and in order:

| # | case | answer |
|---|---|---|
| L4 | member ID empty, instance ID mapped (an administrator removing a static member) | remove that member; NONE |
| L4 | member ID empty, instance ID not mapped | UNKNOWN_MEMBER_ID |
| L5 | the ID is a pending member | forget it; check DJ; NONE |
| L6 | instance ID mapped to another ID | FENCED_INSTANCE_ID |
| L6 | instance ID not mapped, or ID not a member | UNKNOWN_MEMBER_ID |
| L6 | otherwise | remove the member; NONE |

Removing a member answers its parked join with UNKNOWN_MEMBER_ID, then: in Stable and
CompletingRebalance a rebalance starts; in PreparingRebalance DJ is checked; in Empty nothing.
If the leader is removed, a new leader is chosen ([2.2](#22-transitions)).

### 3.5 OffsetCommit v0–9

Versions: v1 adds generation and member ID, and a per-partition commit timestamp. v2–4 add
`retention_time_ms`, which sets `expire_ms` (below). v5+ drop both. v6 adds the leader epoch. v7 adds
the instance ID. Commit metadata is `""` when null. **v0 is refused** (K36): see C0v.

First, per partition, before any group check (Kafka answers these without asking the coordinator):

| # | check | answer for that partition |
|---|---|---|
| C0 | the topic is not in the catalog, or the partition does not exist | UNKNOWN_TOPIC_OR_PARTITION |

If no partition remains, the request is answered without the group checks. Otherwise:

| # | check | answer |
|---|---|---|
| C0v | the version is 0 (Kafka 3.9.1 stores v0 in ZooKeeper, which a KRaft broker refuses) | UNSUPPORTED_VERSION for every partition of the request, including those C0 answered |

Then:

| # | check | answer for every partition left |
|---|---|---|
| C1 | prelude (empty group ID allowed) | the error |
| C2 | the group does not exist, generation < 0 | the group is created in memory, Empty; go on |
| C2 | the group does not exist, generation ≥ 0 | ILLEGAL_GENERATION |
| C3 | the group is Dead | COORDINATOR_NOT_AVAILABLE |
| C4 | generation < 0 and the group is Empty | accept (simple consumer, or an administrator) |
| C5 | generation ≥ 0, or a member ID, or an instance ID is given: instance ID mapped to another ID, FENCED_INSTANCE_ID; not mapped or member not in the group, UNKNOWN_MEMBER_ID; then generation ≠ the group's, ILLEGAL_GENERATION | the error |
| C6 | no generation, no member ID, no instance ID, and the group is not Empty | UNKNOWN_MEMBER_ID |
| C7 | accepted, by state: Empty | store |
| C7 | Stable, PreparingRebalance | SESS restarted; store |
| C7 | CompletingRebalance | REBALANCE_IN_PROGRESS |

Store: a partition whose metadata is longer than 4,096 characters gets OFFSET_METADATA_TOO_LARGE;
the others are written in COMMIT (as several `Submit`s if they pass the size bound of 2.4). If none is valid, nothing is written. A commit in flight marks
its partitions: the retention pass skips them, and OffsetFetch with `require_stable` answers
UNSTABLE_OFFSET_COMMIT for them. The commit time is the owner's clock unless a v1 request sets
it. A v2–4 request with `retention_time_ms` other than −1 stores `expire_ms` = commit time + `retention_time_ms`.

| state of the group | who may commit |
|---|---|
| Empty | generation −1 with no member ID (C4); never a member, because there is none |
| PreparingRebalance, Stable | a member of the current generation (C5); never generation −1 with no member ID (C6) |
| CompletingRebalance | no one: REBALANCE_IN_PROGRESS for a valid member, ILLEGAL_GENERATION for an older generation |

### 3.6 OffsetFetch v0–9

Versions: v1–7 name one group; v2+ may send `topics` null for "all". v7 adds `require_stable`. v8+
send `groups[]`, each with its own `topics`, and answer with one result per group, each with its own
error. v9's member ID and epoch are ignored. For v<8 a group error is the top-level error. **v0 is
refused** (K36): see F0.

| # | check | answer |
|---|---|---|
| F0 | the version is 0 (a ZooKeeper-only read in 3.9.1) | each requested partition: offset −1, metadata `""`, UNSUPPORTED_VERSION |
| F1 | prelude (empty group ID allowed) | the group's error |
| F2 | the group does not exist or is Dead; partitions named | each partition: offset −1, metadata `""`, leader epoch −1, NONE |
| F2 | same, "all topics" | an empty list |
| F3 | `require_stable` and a commit is in flight for the partition | that partition: UNSTABLE_OFFSET_COMMIT, offset −1 |
| F4 | the partition has an offset | offset, leader epoch (−1 if none), metadata, NONE |
| F4 | it has none | offset −1, NONE |

Any group state answers. No topic is checked. The reads go to `groups`
([design.md](design.md#groups)); topic numbers no longer in the catalog are skipped.

### 3.7 Static members

JoinGroup with an empty member ID and an instance ID already mapped replaces the member:

1. The old member's parked join and sync get FENCED_INSTANCE_ID.
2. The member keeps its place and assignment under a new ID; it is the leader if the old one was.
3. SESS starts for the new ID. The old ID's SESS fires on nothing.
4. The new protocols and timeouts are recorded. Then, by state:

| state | what happens | written | answer |
|---|---|---|---|
| Stable, next protocol unchanged | STATIC-WRITE. | STATIC-WRITE | after the write: new member ID, current generation. v9: the leader gets the member list and `skip_assignment` true; others and v<9 get an empty list. For v<9 the `leader` field is the old leader's ID, so no one runs the assignor. |
| Stable, protocol would change | rebalance (T27) | none now | later |
| CompletingRebalance | rebalance, sync waiters get REBALANCE_IN_PROGRESS (T13, T18) | none now | later |
| PreparingRebalance | member updated in place, join parked (T13) | none now | later |
| Empty | impossible: an Empty group has no instance IDs | | |

The restarted process then sends SyncGroup (Stable: its stored assignment). A Heartbeat, SyncGroup,
OffsetCommit or LeaveGroup with the old ID answers FENCED_INSTANCE_ID. Static members expire like
dynamic ones (SESS), and then the instance ID is free: its next join is a new member and starts a
rebalance. A static member that has not rejoined when the join phase ends stays in the group.

### 3.8 DescribeGroups v0–5

Each group ID is answered separately.

| # | check | answer |
|---|---|---|
| S1 | the group ID is null | INVALID_GROUP_ID, state `""` |
| S2 | not ready, loading, or not the owner | COORDINATOR_NOT_AVAILABLE, COORDINATOR_LOAD_IN_PROGRESS, NOT_COORDINATOR; state `""` |
| S3 | the group does not exist | NONE, state `Dead`, protocol type `""`, no members |
| S4 | Stable | state, protocol type, protocol name, and each member: ID, instance ID (v4+), client ID, host, subscription, assignment |
| S4 | any other state | state, protocol type, protocol `""`, each member with its ID, instance ID, client ID and host; subscription and assignment empty |

State names are `Empty`, `PreparingRebalance`, `CompletingRebalance`, `Stable`, `Dead`. For v3+
with `include_authorized_operations`, no ACLs means every group operation is allowed.

### 3.9 ListGroups v0–5

| # | check | answer |
|---|---|---|
| Z1 | not ready | COORDINATOR_NOT_AVAILABLE, no groups |
| Z2 | a group is loading on this broker | ListGroups waits for the load, like any request (D12) |
| Z3 | `states_filter` (v4+) non-empty | only groups whose state name, compared in lower case, is listed |
| Z4 | `types_filter` (v5) non-empty | the types are read in lower case; unknown names read as `unknown`; if `classic` is not among them, no group is listed |

Each entry: group ID, protocol type (`""` if none), state, type `classic`. A broker lists only the
groups it owns ([design.md](design.md#groups)); a loaded group reports its live state, an unloaded
one the state of its `g/{num}`.

### 3.10 DeleteGroups v0–2

Duplicate IDs are dropped. Each group is answered separately.

| # | check | answer |
|---|---|---|
| X1 | prelude (empty ID allowed; null invalid) | INVALID_GROUP_ID, COORDINATOR_NOT_AVAILABLE, COORDINATOR_LOAD_IN_PROGRESS, NOT_COORDINATOR |
| X2 | the group does not exist or is Dead | GROUP_ID_NOT_FOUND |
| X3 | Stable, PreparingRebalance, CompletingRebalance | NON_EMPTY_GROUP |
| X4 | Empty | the group goes Dead and is dropped; DELETE-GROUP; NONE |

### 3.11 OffsetDelete v0

| # | check | answer |
|---|---|---|
| W0 | per partition: the topic or partition does not exist | UNKNOWN_TOPIC_OR_PARTITION |
| W1 | prelude (here an empty group ID is invalid) | group error |
| W2 | the group does not exist or is Dead | GROUP_ID_NOT_FOUND |
| W3 | Empty | delete every named offset (OFFSET-DELETE: `Submit[Check ge/{n} @f, Delete go/… for up to 98 partitions]`); NONE for each, even if there was none |
| W4 | not Empty, protocol type `consumer` | each partition: GROUP_SUBSCRIBED_TO_TOPIC if a member subscribes to its topic (or the subscriptions are unknown); otherwise deleted, NONE |
| W5 | not Empty, any other protocol type | group error NON_EMPTY_GROUP |

## 4. Walk-throughs

Time is seconds on the owner's clock. The owner is broker 3. "Written" is a name from
[2.4](#24-the-writes). "State" is the owner's state after the row. Heartbeats not listed are
answered NONE and only restart SESS. The tables show the deletes of the old generation's member
keys as a `Submit` of their own, in the row after the write; they are in the same `Submit` as the
record whenever it fits the bounds of [2.4](#24-the-writes).

### (a) The first join of three consumers

`groups` = 8; there is no `gn/payments-svc`. The group does not exist; the first JoinGroup creates
it in memory.

| # | time | who | request or timer | state after | written | answer |
|---|---|---|---|---|---|---|
| 1 | 0.00 | c1 | JoinGroup v9, member ID `""` | Empty, generation 0; c1 pending, PEND 45 s | none | MEMBER_ID_REQUIRED, `consumer-1-9b2e…` |
| 2 | 0.02 | c2 | JoinGroup, `""` | Empty; c1, c2 pending | none | MEMBER_ID_REQUIRED, `consumer-2-4c71…` |
| 3 | 0.05 | c1 | JoinGroup, `consumer-1-9b2e…` | PreparingRebalance; c1 member and leader; IJ 3 s (ends at 3.05), remaining 297 s; NEW(c1) 300 s; `newMemberAdded` false | none | parked |
| 4 | 0.07 | c2 | JoinGroup, `consumer-2-4c71…` | PreparingRebalance; `newMemberAdded` true | none | parked |
| 5 | 1.20 | c3 | JoinGroup, `""` | PreparingRebalance; c3 pending, PEND(c3) 45 s | none | MEMBER_ID_REQUIRED, `consumer-3-e05a…` |
| 6 | 1.25 | c3 | JoinGroup, `consumer-3-e05a…` | PreparingRebalance; `newMemberAdded` true | none | parked |
| 7 | 3.05 | owner | IJ expires | PreparingRebalance; `newMemberAdded` was set and remaining > 0: the flag is cleared; second IJ of min(3, 297) = 3 s, ends 6.05 | none | none |
| 8 | 6.05 | owner | second IJ expires | CompletingRebalance, generation 1; protocol `range` (all three vote for it); leader c1; SESS 45 s for each; NEW stopped; DS 300 s | none | c1: generation 1, leader c1, members c1, c2, c3 with their subscriptions. c2 and c3: generation 1, leader c1, no members. |
| 9 | 6.10 | c2 | SyncGroup generation 1, no assignments | CompletingRebalance | none | parked |
| 10 | 6.11 | c3 | SyncGroup generation 1 | CompletingRebalance | none | parked |
| 11 | 6.30 | c1 | SyncGroup generation 1, with 3 assignments | CompletingRebalance, write in flight | NEW-GROUP: `Submit[Put groups = 9 @v, Put gn/payments-svc = 9 if absent, Put g/9 = {EMPTY, 0} if absent, Put ge/9 = {3, run 42, 6.30} if absent]`. Then SYNC-WRITE: `Submit[Check ge/9 @f, Put g/9 = {STABLE, 1, consumer, range, c1, 6.05}, Put gm/9/1/c1, Put gm/9/1/c2, Put gm/9/1/c3]` | parked |
| 12 | 6.36 | owner | SYNC-WRITE succeeded | Stable, generation 1; SESS restarted for each; DS ends | none | c1, c2, c3: their assignments, protocol type `consumer`, protocol `range` |

Notes:
- A client on JoinGroup v0–3 skips rows 1, 2 and 5: it joins at once with an empty ID.
- Any member that joins after the first and before 3.05 makes the phase end at 6.05, not 3.05. Had no one else joined, it would end at 3.05.
- Row 11 is the group's first write. No earlier request wrote anything.

### (b) A fourth consumer joins a Stable group

`g/9` is STABLE, generation 7, leader c1, members c1, c2, c3 (design G2). All join with
`rebalance_ms` 300000.

| # | time | who | request or timer | state after | written | answer |
|---|---|---|---|---|---|---|
| 1 | 0.00 | c4 | JoinGroup `""` | Stable; c4 pending | none | MEMBER_ID_REQUIRED, `consumer-4-77d3…` |
| 2 | 0.02 | c4 | JoinGroup, its ID | PreparingRebalance; DJ 300 s; NEW(c4) | none | parked |
| 3 | 1.10 | c2 | Heartbeat generation 7 | PreparingRebalance; SESS(c2) restarted | none | REBALANCE_IN_PROGRESS |
| 4 | 1.12 | c2 | JoinGroup, its ID | PreparingRebalance; 2 of 4 joined | none | parked |
| 5 | 2.00 | c3 | Heartbeat, then JoinGroup (2.02) | 3 of 4 joined | none | REBALANCE_IN_PROGRESS, then parked |
| 6 | 2.20 | c1 | Heartbeat, then JoinGroup (2.22) | 4 of 4 joined: DJ ends early. CompletingRebalance, generation 8, protocol `range`, leader c1; DS 300 s | none | c1: members c1–c4. c2, c3, c4: generation 8, no members. |
| 7 | 2.30 | c2, c3, c4 | SyncGroup generation 8 | CompletingRebalance | none | parked |
| 8 | 2.40 | c1 | SyncGroup generation 8 with 4 assignments | CompletingRebalance, write in flight | SYNC-WRITE: `Submit[Check ge/9 @f, Put g/9 = {STABLE, 8, …}, Put gm/9/8/c1, …/c2, …/c3, …/c4]` | parked |
| 9 | 2.43 | owner | SYNC-WRITE succeeded | Stable, generation 8 | `Submit[Check ge/9 @f, Delete gm/9/7/c1, gm/9/7/c2, gm/9/7/c3]` | all four: their assignments |

If c1 had not sent JoinGroup by 300 s, DJ would expire and c1 would be removed (it is dynamic);
the leader would be the member with the lowest ID that did rejoin.

### (c) A member crashes and its session expires

Stable, generation 7, members c1 (leader), c2, c3. c3 last heartbeated at −1.0; its SESS ends at
44.0. No one sees a disconnect: Kafka does not act on one.

| # | time | who | request or timer | state after | written | answer |
|---|---|---|---|---|---|---|
| 1 | 0.00 | c3 | crashes | Stable | none | none |
| 2 | 44.00 | owner | SESS(c3) expires, no liveness | c3 removed; PreparingRebalance; DJ 300 s | none | none |
| 3 | 44.50 | c1 | Heartbeat generation 7 | PreparingRebalance | none | REBALANCE_IN_PROGRESS |
| 4 | 44.52 | c1 | JoinGroup | 1 of 2 joined | none | parked |
| 5 | 45.20 | c2 | Heartbeat, then JoinGroup (45.22) | 2 of 2 joined; DJ ends early: CompletingRebalance, generation 8, leader c1 | none | c1: members c1, c2; c2: no members |
| 6 | 45.30 | c1 | SyncGroup with 2 assignments; c2's SyncGroup arrived at 45.25 | write in flight | SYNC-WRITE: `Submit[Check ge/9 @f, Put g/9 = {STABLE, 8, …}, Put gm/9/8/c1, Put gm/9/8/c2]` | parked |
| 7 | 45.34 | owner | succeeded | Stable, generation 8 | `Submit[Check ge/9 @f, Delete gm/9/7/c1, …/c2, …/c3]` | c1, c2: assignments |

If c3 had been the leader, the leader would be the member with the lowest ID of those that rejoin,
and `g/9`'s `leader` in row 6 would name it. If c1 and c2 had hung instead of rejoining, DJ would
expire after 300 s and remove them.

### (d) The leader leaves

Stable, generation 7, leader c1, members c1, c2, c3. c1 closes cleanly.

| # | time | who | request or timer | state after | written | answer |
|---|---|---|---|---|---|---|
| 1 | 0.00 | c1 | LeaveGroup v5, members `[{member_id: c1, reason: "the consumer is being closed"}]` | c1 removed; leader is now c2 (lowest ID of c2, c3); PreparingRebalance; DJ 300 s | none | `members[0]` NONE, top-level NONE |
| 2 | 1.00 | c2 | Heartbeat generation 7, then JoinGroup (1.02) | PreparingRebalance; 1 of 2 joined | none | REBALANCE_IN_PROGRESS, then parked |
| 3 | 2.00 | c3 | Heartbeat, then JoinGroup (2.02) | 2 of 2: CompletingRebalance, generation 8, leader c2 (it rejoined) | none | c2: members c2, c3; c3: no members |
| 4 | 2.10 | c2 | SyncGroup with 2 assignments | write in flight | SYNC-WRITE: `Submit[Check ge/9 @f, Put g/9 = {STABLE, 8, …, leader c2}, Put gm/9/8/c2, Put gm/9/8/c3]` | parked |
| 5 | 2.14 | owner | succeeded | Stable, generation 8 | `Submit[Check ge/9 @f, Delete gm/9/7/c1, …/c2, …/c3]` | c2, c3: assignments |

If c1 had instead crashed, rows 2–5 are the same, starting when SESS(c1) expires.
If c2 and c3 had both left too, the last leave would find no members: EMPTY-WRITE
`Submit[Check ge/9 @f, Put g/9 = {EMPTY, 8, consumer, "", "", now}]`, then the deletes of `gm/9/7/…`.

### (e) A static member restarts within its session timeout

Members are static: c2 has instance ID `payments-svc-2` and member ID `payments-svc-2-5d90…`; c1 is
the leader. Stable, generation 7, protocol `range`.

| # | time | who | request or timer | state after | written | answer |
|---|---|---|---|---|---|---|
| 1 | 0.00 | c2 | its process is killed | Stable | none | none |
| 2 | 10.00 | c2′ | JoinGroup v9, member ID `""`, instance ID `payments-svc-2` | Stable; member c2 renamed to `payments-svc-2-b3f1…`; SESS 45 s from 10.00; protocol unchanged | STATIC-WRITE: `Submit[Check ge/9 @f, Put g/9 = {STABLE, 7, …, leader c1}, Delete gm/9/7/payments-svc-2-5d90…, Put gm/9/7/payments-svc-2-b3f1…]` | parked until the write |
| 3 | 10.04 | owner | STATIC-WRITE succeeded | Stable, generation 7; SESS 45 s from 10.04 | none | c2′: member ID `payments-svc-2-b3f1…`, generation 7, leader c1, no members, `skip_assignment` false |
| 4 | 10.06 | c2′ | SyncGroup generation 7 | Stable | none | its stored assignment (the same partitions as before) |
| 5 | 12.00 | zombie | Heartbeat with `payments-svc-2-5d90…` | Stable | none | FENCED_INSTANCE_ID |
| 6 | 44.00 | owner | the old SESS fires | Stable; nothing: the old ID is no longer a member | none | none |

No rebalance happens and no other member is told.

Variants:
- **c2′ starts after 44.0** (the old SESS ended): at 44.0 c2 is removed and the group rebalances
  without it (as in (c)); the instance ID is free. c2′'s join is then a new static member, a
  rebalance starts, and the generation rises.
- **c1 is the one restarted:** row 2 has `leader` `payments-svc-1-…` (the new ID) in the
  STATIC-WRITE. For v9, c1′ gets the member list and `skip_assignment` true, so it does not run
  the assignor. For v<9, `leader` in the answer is the old ID, so c1′ is a follower.
- **The restart changes its protocols** so that the voted protocol would change: no STATIC-WRITE
  and a rebalance (T27).

### (f) Cooperative-sticky: two rounds

`orders` has 12 partitions. Stable, generation 7, protocol `cooperative-sticky`, c1 owns 0–3, c2
4–7, c3 8–11, leader c1. c4 joins. The owner sees two ordinary rebalances; the second begins
because the first changes members' subscriptions (the Java client puts the partitions it owns
in its subscription).

| # | time | who | request or timer | state after | written | answer |
|---|---|---|---|---|---|---|
| 1 | 0.00–2.22 | c4, c2, c3, c1 | as (b) rows 1–6 | CompletingRebalance, generation 8, leader c1 | none | joins answered |
| 2 | 2.40 | c1 | SyncGroup with the round-1 assignment: c1 0–2, c2 4–6, c3 8–10, c4 none (3, 7, 11 are owned and not given away yet) | write in flight | SYNC-WRITE: `Submit[Check ge/9 @f, Put g/9 = {STABLE, 8, …}, Put gm/9/8/c1…c4]` | parked |
| 3 | 2.43 | owner | succeeded | Stable, generation 8 | `Submit[Check ge/9 @f, Delete gm/9/7/…]` | each member its round-1 assignment |
| 4 | 2.50 | c1, c2, c3 | OffsetCommit generation 8 for 3, 7, 11, then JoinGroup with subscriptions that now list only what they still own | Stable, so the commits are accepted | COMMIT per member | NONE for the commits |
| 5 | 2.52 | c1 | JoinGroup (the leader) | PreparingRebalance; DJ 300 s | none | parked |
| 6 | 2.53 | c2, c3 | JoinGroup with changed metadata (or Heartbeat answered REBALANCE_IN_PROGRESS, then JoinGroup) | PreparingRebalance | none | parked |
| 7 | 2.60 | c4 | Heartbeat generation 8 | PreparingRebalance | none | REBALANCE_IN_PROGRESS |
| 8 | 2.62 | c4 | JoinGroup, its ID | 4 of 4: CompletingRebalance, generation 9, leader c1 | none | c1: members; others: none |
| 9 | 2.75 | c1 | SyncGroup with the round-2 assignment: 3, 7, 11 to c4 | write in flight | SYNC-WRITE: `Submit[Check ge/9 @f, Put g/9 = {STABLE, 9, …}, Put gm/9/9/c1…c4]` | parked |
| 10 | 2.79 | owner | succeeded | Stable, generation 9 | `Submit[Check ge/9 @f, Delete gm/9/8/…]` | each member its final assignment |

Two writes and two generations for one new consumer. A member that did not lose a partition does
not rejoin by itself; it joins when its heartbeat answers REBALANCE_IN_PROGRESS.

### (g) The owner fails over while the group is Stable

`b/3` last heartbeated at −2; a broker is dead when its record has not changed for 9 s, and other
brokers read `b/` every 2 s (K30; design). `g/9` is STABLE, generation 7, members c1, c2, c3, leader
c1. Broker 5 wins `payments-svc` once broker 3 is dead (design G3).

| # | time | who | request or timer | state after (broker 5) | written | answer |
|---|---|---|---|---|---|---|
| 1 | 0.00 | broker 3 | freezes (a long pause, or a partition) with a commit in flight | the group is not loaded anywhere else | none | none |
| 2 | 1.10 | c1 | Heartbeat to broker 3 | not loaded | none | no answer; c1 asks FindCoordinator and keeps getting broker 3 |
| 3 | 8.50 | broker 5 | its read of `b/` finds broker 3 dead (unchanged since the read at −1.50) | broker 5 now wins `payments-svc` | none | none |
| 4 | 10.00 | c2 | FindCoordinator, then Heartbeat generation 7 to broker 5 (it waits for the load) | loading | LOAD: `Get gn/payments-svc` (9), `Get ge/9`, `Submit[Put ge/9 = {5, run 17, 10.00} @v]`; then `Get g/9`, `Scan gm/9/` | NONE, once the load is done (row 5) |
| 5 | 10.05 | broker 5 | LOAD done | Stable, generation 7, leader c1, 3 members; SESS 45 s for each from 10.05 | | |
| 6 | 10.10 | c1, c3 | Heartbeat generation 7 | Stable | none | NONE |
| 7 | 10.30 | broker 3 | wakes and sends the COMMIT it had in flight: `Submit[Check ge/9 @f-old, Put go/9/17/3]` | broker 3 unloads (T29) | the `Submit` aborts at op 0, `Check ge/9`: broker 5 wrote `ge/9` | NOT_COORDINATOR |

No rebalance, no generation change. No member is removed before 55.05 (10.05 + 45) for lack of
heartbeats to the new owner. Variants:
- **The failover takes longer than the clients' own session (45 s):** the Java client then drops
  out of the group itself and rejoins with its member ID. That is a JoinGroup in a Stable group: the
  leader's forces a rebalance (T23).
- **Broker 3 crashed instead of freezing:** rows 1–6 are the same; row 7 does not happen.
- **Broker 3 comes back and wins again later:** it LOADs (it writes `ge/9` again), fencing broker 5, and
  broker 5 unloads (T29): parked joins and syncs get NOT_COORDINATOR.
- **A new broker 5 joins while broker 3 is alive and wins `payments-svc`** (design G3): broker 3
  answers NOT_COORDINATOR when it sees its view change, and unloads (O3).

### (h) The owner fails over mid-rebalance

`g/9` STABLE, generation 7, members c1 (leader), c2, c3. Each offers two protocols, `range` and
`cooperative-sticky`, and the group's protocol is `range`. c4 starts joining as in (b). Broker 3
fails at 1.50.

| # | time | who | request or timer | state after | written | answer |
|---|---|---|---|---|---|---|
| 1 | 0.00–1.12 | c4, c2 | as (b) rows 1–4 | broker 3: PreparingRebalance, c4 and c2 parked, c1 and c3 not yet rejoined | none | |
| 2 | 1.50 | broker 3 | crashes | the rebalance exists nowhere else; nothing of it was written; pending member c4's ID is lost; parked joins are lost with the connections | none | none |
| 3 | 10.00 | broker 5 | finds broker 3 dead and wins the group | | | |
| 4 | 10.20 | c2 | JoinGroup, its ID, offering `range` and `cooperative-sticky` | LOAD first: Stable, generation 7, 3 members (each holding only `range`); SESS 45 s | LOAD | none yet: the request waits for the load |
| 5 | 10.25 | broker 5 | LOAD done; c2's JoinGroup is handled | the loaded c2 holds one protocol, c2 offers two: no match: PreparingRebalance; DJ 300 s | none | parked |
| 6 | 10.45 | c4 | JoinGroup with its old ID | PreparingRebalance | none | UNKNOWN_MEMBER_ID (it is no member and not pending); the client resets its ID |
| 7 | 10.46 | c4 | JoinGroup `""` | | none | MEMBER_ID_REQUIRED |
| 8 | 10.50 | c4 | JoinGroup with the new ID | PreparingRebalance; c4 and c2 joined, pending none | none | parked |
| 9 | 11.00 | c1, c3 | Heartbeat generation 7, then JoinGroup | | none | REBALANCE_IN_PROGRESS, then parked; after c3, 4 of 4: CompletingRebalance, generation 8 |
| 10 | 11.30 | c1 | SyncGroup with 4 assignments | write in flight | SYNC-WRITE: `Submit[Check ge/9 @f, Put g/9 = {STABLE, 8, …}, Put gm/9/8/c1…c4]`, then `Delete gm/9/7/…` | the four assignments |

Generation 8 is visible for the first time in row 10. If broker 3 had died after issuing generation
8 to its members but before the write, members holding generation 8 would get ILLEGAL_GENERATION
from broker 5 (it is at 7) and rejoin; broker 5's own generation 8 would be a different one with the
same number.

### (i) An OffsetCommit during a rebalance

`g/9` STABLE, generation 7, members c1 (leader), c2, c3; c4 joins at 0.00 as in (b).

| # | time | who | request or timer | state after | written | answer |
|---|---|---|---|---|---|---|
| 1 | 0.02 | c4 | JoinGroup, its ID | PreparingRebalance | none | parked |
| 2 | 0.50 | c2 | OffsetCommit generation 7, member c2, `orders` 3 → 1250 | PreparingRebalance; SESS(c2) restarted | COMMIT: `Submit[Check ge/9 @f, Put go/9/17/3 = {1250, -1, "", now}]` | NONE: a rebalance in preparation still takes commits of the old generation |
| 3 | 2.18 | c2 | OffsetCommit generation 7, `orders` 9 → 800 | PreparingRebalance | COMMIT in flight | |
| 4 | 2.20 | c1 | the last JoinGroup: DJ ends early | CompletingRebalance, generation 8 | none | joins answered |
| 5 | 2.25 | c3 | OffsetCommit generation 7 | CompletingRebalance | none | ILLEGAL_GENERATION (the generation has moved on) |
| 6 | 2.26 | c3 | OffsetCommit generation 8 | CompletingRebalance | none | REBALANCE_IN_PROGRESS |
| 7 | 2.40 | c1 | SyncGroup with the assignments | CompletingRebalance, write in flight | SYNC-WRITE | parked |
| 8 | 2.44 | owner | the COMMIT of row 3 lands, then the SYNC-WRITE (a group's writes go in order): both start with `Check ge/9 @f`, which neither changes | Stable, generation 8 | deletes of `gm/9/7/…` | row 3: NONE (it was valid when accepted); the assignments |
| 9 | 2.50 | c3 | OffsetCommit generation 7 | Stable | none | ILLEGAL_GENERATION (G4) |
| 10 | 2.51 | c9 | OffsetCommit, an unknown member ID | Stable | none | UNKNOWN_MEMBER_ID |
| 11 | 2.52 | c4 | OffsetCommit generation 8 | Stable; SESS(c4) restarted | COMMIT | NONE |

Row 2 shows why a commit is allowed during PreparingRebalance: heartbeats in that state answer
REBALANCE_IN_PROGRESS, so a consumer learns of the rebalance and may commit before it rejoins.

### (j) A simple-consumer commit with generation −1

Group `batch-reader` (a tool that assigns partitions itself). `groups` = 9; there is no
`gn/batch-reader`.

| # | time | who | request or timer | state after | written | answer |
|---|---|---|---|---|---|---|
| 1 | 0 | tool | OffsetCommit v8, generation −1, member ID `""`, `orders` 3 → 1250 | the group is created in memory: Empty, generation 0, no protocol type | NEW-GROUP: `Submit[Put groups = 10 @v, Put gn/batch-reader = 10 if absent, Put g/10 = {EMPTY, 0, "", "", "", now} if absent, Put ge/10 = {3, run 42, now} if absent]`; then COMMIT: `Submit[Check ge/10 @f, Put go/10/17/3 = {1250, -1, "", now}]` | NONE |
| 2 | 60 | tool | OffsetCommit generation −1, `orders` 3 → 1400 | Empty | COMMIT | NONE |
| 3 | 61 | tool | OffsetCommit generation 5, member ID `""` | Empty | none | UNKNOWN_MEMBER_ID (the group exists; it has no such member). On a group that does not exist the answer would be ILLEGAL_GENERATION. |
| 4 | 62 | tool | OffsetFetch `orders` 3 | Empty | `Get go/10/17/3` | 1400 |
| 5 | 63 | other | OffsetCommit generation −1, member ID `""` to Stable group `payments-svc` | Stable | none | UNKNOWN_MEMBER_ID: a non-empty group takes only members |
| 6 | 64 | other | OffsetCommit generation −1, member ID c1 to `payments-svc` | Stable | none | ILLEGAL_GENERATION: a member ID makes it a member's commit |
| 7 | 7 days after row 2 | owner | retention pass: no protocol type, so each offset by its commit time | Empty | `Submit[Check ge/10 @f, Delete go/10/17/3 @v]`; then, no offsets left, DELETE-GROUP | none |

The tool never joined, so the group has no protocol type and no `gm` keys, and its offsets expire
by their own commit time.

## 5. Invariants for the simulation

A deterministic simulation can check these after every step. "Visible" means in `groups`.

| # | invariant |
|---|---|
| I1 | **One visible generation.** For each group at most one generation is visible: `g/{num}` names it, and `gm/{num}/{gen}/` holds exactly its members (once the `Submit`, or the last page, has landed). The visible generation never decreases, and rises by at least 1 with each SYNC-WRITE and EMPTY-WRITE. A STATIC-WRITE leaves it unchanged. |
| I2 | **A replaced owner's writes abort.** After a LOAD of group g by broker B, no `Submit` made by any other broker that starts with `Check ge/{num}` at an older version commits. |
| I3 | **A commit lands only for the current generation, or generation −1 on a group with no members.** At the moment COMMIT is issued: either the commit's generation equals the owner's current generation, its member exists, the instance ID (if any) is mapped to it, and the state is Stable or PreparingRebalance; or the generation is −1 and the group is Empty, whatever member ID or instance ID was sent, as in Kafka 3.9.1 (row C4 of [3.5](#35-offsetcommit)). |
| I4 | **No commit during CompletingRebalance, and none from a replaced static member ID.** |
| I5 | **At most one leader, and it is a member.** In every state with members, the leader is one of them; the visible `leader` of a Stable group is a member of the visible generation. |
| I6 | **One member ID per instance ID, one instance ID per member ID.** After a replacement the old ID answers FENCED_INSTANCE_ID everywhere. |
| I7 | **No write on the hot path.** A JoinGroup, Heartbeat, LeaveGroup or follower's SyncGroup, a session expiry, and a MEMBER_ID_REQUIRED answer make no `Submit`; only the events in 2.4 do. |
| I8 | **Fencing is exact.** A group `Submit` aborts at op 0 if and only if another broker wrote `ge/{num}` after this owner did. |
| I9 | **A rebalance ends only as the timers say.** DJ ends early only if every member is parked in a join and no member is pending; IJ never ends early; DS ends early only when every member has synced. |
| I10 | **Every dynamic member that is not parked is removed within its session timeout** after its last liveness, and none is removed earlier. After a LOAD, no member is removed before the load time plus its session timeout. |
| I11 | **Every parked request is answered.** Each parked JoinGroup or SyncGroup ends in an answer by completion, a timer (NEW, PEND), FENCED_INSTANCE_ID, or NOT_COORDINATOR on unload. None stays parked after its member is removed. |
| I12 | **The assignment sent is the assignment written.** A member's SyncGroup answer of a generation equals its `assignment` in `gm/{num}/{gen}/{member}`, and no member is answered Stable without its SYNC-WRITE having landed. |
| I13 | **A generation number can be issued twice only across owners.** Within one owner's life each number is issued at most once; after a failover, a number that was spent and never written can be issued again, but its first visible appearance is the new one. Members of the spent one answer ILLEGAL_GENERATION or UNKNOWN_MEMBER_ID. |
| I14 | **Empty means no members.** An Empty group (memory and `groups`) has no member and no `gm` key under its visible generation; a non-Empty Stable group has at least one. |
| I15 | **Offsets are written only by a `Submit` that starts with `Check ge/{num}`.** No `go/` key changes without it, except the job that clears a deleted group's keys (it runs after `ge/{num}` is gone). |
| I16 | **Retention never deletes what the rules keep.** Nothing is deleted from a group in PreparingRebalance or CompletingRebalance, from an Empty group with a protocol type before `state_ms` + 7 days, from a topic a Stable consumer group subscribes to, or an offset with a commit in flight, and an offset with `expire_ms` expires exactly when `now ≥ expire_ms` and its group state allows expiry. An Empty group with no offsets is deleted in the pass that finds it. |
| I17 | **OffsetFetch never shows a deleted topic's offsets,** and never a stale owner's: it reads `groups` (Linearizable). |
| I18 | **Group deletion is complete.** After DeleteGroups succeeds and its job finishes, no `gn/`, `g/`, `gm/` or `go/` key of the number remains, and the same name gets a new number on its next write. |
| I19 | **Liveness.** If every member of a PreparingRebalance group keeps heartbeating and rejoins, the join phase ends by DJ's end; if the leader syncs, the group is Stable within the write's time. |

## 6. Differences from Kafka 3.9.1

| # | difference | reason |
|---|---|---|
| D1 | **A group is loaded when its first request reaches the owner,** one group at a time, from `groups`. Kafka loads the whole offsets partition when a broker becomes its leader. | There is no offsets topic or partition to replay (K32). A load takes milliseconds, so requests wait for it; one that lasts over 5 s answers as Kafka does while loading. |
| D2 | **Fencing is the key `ge/{num}`, checked first by every group `Submit`,** not a coordinator epoch. A fenced write answers NOT_COORDINATOR. | K32. A key separate from `g/{num}` keeps the owner's own writes from aborting each other. |
| D3 | **A write is a pulicat `Submit`,** retried with the same `txn_id` until pulicat answers. After 5 s (`offsets.commit.timeout.ms`) the waiting requests get Kafka's timeout errors; the outcome is applied when it arrives. Failures map to Kafka's errors ([2.5](#25-write-failures)). | There is no log append. |
| D4 | **Offsets of a deleted topic are removed by the next retention pass (within 10 minutes), not at deletion.** OffsetFetch hides them at once. | Topics are keyed by number (K20); no coordinator call is made on topic deletion. |
| D5 | **Limits (K34):** a group name of at most 1,000 bytes, and a member's subscription and assignment of at most 64 KiB together. A member ID holds at most the first 200 bytes of the client or instance ID. Offset metadata is limited to 4,096 **characters**, as in Kafka. | Pulicat's key and value limits. |
| D6 | **`ge/{num}` is written at load.** Kafka writes nothing at load. | It is the fence (K32). |
| D7 | **Where Kafka leaves a choice to hash-map order, the owner picks:** the new leader after the leader leaves or expires is the member with the lowest member ID; a tie in the protocol vote goes to the lowest protocol name. | A deterministic simulation needs one answer; Kafka's order is not a promise. |
| D8 | **No ACLs.** GROUP_AUTHORIZATION_FAILED and TOPIC_AUTHORIZATION_FAILED are never answered; DescribeGroups `authorized_operations` lists every operation. | compatibility.md: no ACLs. |
| D9 | **A group `Submit` is bounded by 99 ops and about 300 KiB,** so a SYNC-WRITE or COMMIT pages at whichever comes first. A LOAD deletes the member keys of every generation but the visible one. | Pulicat's limits of 100 ops and 350 KiB; a write cut short by a change of owner must not leave members of a generation that was never visible. |
| D10 | **ListGroups lists groups from `groups` for groups the owner has not loaded,** and live state for loaded ones. | The owner loads lazily (D1). |
| D11 | **A member's waiting JoinGroup or SyncGroup that is replaced by a second one from the same member is answered REBALANCE_IN_PROGRESS.** Kafka keeps only the newer request and never answers the older one. | Every waiting request ends in an answer (I11). |
| D12 | **A request that arrives while its group loads waits for the load, up to 5 s.** Kafka answers COORDINATOR_LOAD_IN_PROGRESS at once. | A load is a few reads and one write, and the first request for a new group would otherwise fail once ([2.6](#26-loading-and-unloading)). |
