# Deterministic Simulation Testing in Rust: A Theater of State Machines (notes)

> **Source:** [Polar Signals blog](https://www.polarsignals.com/blog/posts/2025/07/08/dst-rust), by Alfonso Subiotto Marqués, July 8, 2025.
> These are summary notes in my own words, not the original text. Read the post itself for the full article, code and diagram.

## Context

- This follows Polar Signals' 2024 post on DST for **FrostDB**, which is written in Go ([Mostly DST in Go](https://www.polarsignals.com/blog/posts/2024/05/28/mostly-dst-in-go)).
- Since then, the team has been building a **new database in Rust that is backed by object storage** ([announcement](https://www.polarsignals.com/blog/posts/2025/06/18/new-database)). The post doesn't name it.
- **DST** (deterministic simulation testing) runs randomized integration tests of the whole system. Any failure can be replayed exactly by reusing the same random seed, which makes debugging much faster.
- The post explains how they built DST into the new database from day one, and compares that with how they added it to FrostDB afterwards.

## The four ingredients of DST

To get determinism you need to control four things:

1. **Concurrency**, meaning how tasks are scheduled (required)
2. **Time** (required)
3. **Randomness** (required)
4. **Failure injection** (optional, but this is where most of DST's bug-finding power comes from)

**The FrostDB/Go approach:** the Go runtime spreads goroutines across OS threads, so the runtime controls scheduling. The team forced single-threaded execution (via WASM) and made scheduling deterministic. This found real data-loss and duplication bugs. Failure injection was limited, though: each failure type needed its own interface, such as an in-memory VFS. Injecting faults at the scheduler level would have meant modifying the Go runtime.

**Rust options:** [madsim](https://github.com/madsim-rs/madsim), from RisingWave, is a deterministic executor that drops in for tokio and can inject some failures. The authors think it's a good choice for an *existing* codebase. Because they were starting from scratch, they chose to control all four ingredients themselves.

## Architecture: state machines

- Inspired by the actor model in the [sled simulation guide](https://sled.rs/simulation.html).
- Every component is a **single-threaded state machine**.
- **In production**, a *driver* wraps each state machine, sends its messages over the network and handles its outputs.
- **In tests**, one thread runs an event loop that routes all messages through a **message bus**.
- All interaction goes through one messaging interface. The authors call this "dimensionality reduction": with only one way for components to interact, state changes and side effects are easier to reason about and test.

### The `StateMachine` trait (described)

The trait has two synchronous methods. Each takes `&mut self` and returns an optional list of `(Message, Destination)` pairs to send:

| Method | Purpose |
|---|---|
| `receive(message)` | Handles a message from another component and returns any messages to send in response. |
| `tick(current_time)` | Called periodically for timer-driven work such as flushing buffers. It is the only way to produce messages that don't respond to an input. |

State changes *only* through `receive` and `tick`. So the state of the whole system is the combined state of its state machines, and tests can simulate it running exactly as it does in production.

## The message bus as "director"

The bus is the only thing that calls `tick` or delivers messages. That puts all four ingredients in one place:

- **Scheduling:** in a single-threaded loop, the bus either ticks a randomly chosen state machine or delivers a queued message to its destination's `receive`. The trait has no `async`, so the compiler prevents state machines from spawning futures. Each call runs to completion. Scheduling comes down to the order in which messages are applied.
- **Time:** state machines never read the system clock. They only see the timestamp passed to `tick`. In production that is real time. In tests the bus picks it, so tests can skip ahead or manipulate time any way they like.
- **Randomness:** one seeded PRNG makes every random choice: reordering events, choosing which machine to tick, and injecting failures. The seed is printed at the start of each test so a run can be reproduced.
- **Failure injection:** the usual approach builds a randomly failing fake for each dependency interface and passes an RNG into each one. Here, dependencies such as IO are themselves state machines, so an IO write is just another message. The bus can fail any message (before or after delivery), reorder it, or drop it. Failure injection is written **once**, in the bus.

## Disadvantages

- **Cognitive overhead:** core logic has to live inside state machines, and that is hard to enforce. In practice some logic ends up in the production driver, where DST doesn't test it. The team expects this to improve as the architecture settles.
- **External dependencies:**
  - Nondeterministic dependencies, such as UUID generation, have to be mocked in tests.
  - Deterministic dependencies can be wrapped in a state machine.
  - Dependencies that spawn futures run under `block_on` in tests.
  - Every dependency reduces coverage, so the team plans to remove as many as it can over time.

## Conclusions and lessons learned

- For an **existing** system, third-party tools are the practical choice (WASM plus a modified runtime for Go, madsim for Rust), because a rewrite usually costs too much.
- For a **new** system, the state-machine design is simpler and more powerful. The team gave up the freedom to "just write code" and gained direct control over every DST ingredient.
- Results so far: **two critical bugs** found in the new Rust database, one causing data loss and one causing data duplication.
- An extra benefit is that state transitions are easier to reason about. The authors think the upfront cost pays off over time.

## Is the code open source?

The post doesn't say the new Rust database or its DST harness is open source, and it doesn't link to a repository for either. It only links to the company's GitHub org, [github.com/polarsignals](https://github.com/polarsignals), where projects like FrostDB and Parca are public.

## References

- Original post: https://www.polarsignals.com/blog/posts/2025/07/08/dst-rust
- madsim: https://github.com/madsim-rs/madsim
- sled simulation guide: https://sled.rs/simulation.html
- FrostDB DST in Go: https://www.polarsignals.com/blog/posts/2024/05/28/mostly-dst-in-go
- New database announcement: https://www.polarsignals.com/blog/posts/2025/06/18/new-database
