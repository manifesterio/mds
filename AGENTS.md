# Rules for coding agents

Claude Code, Cursor and other coding agents read this file. `CLAUDE.md` imports it, so the rules
stay in one place. People start with the [README](README.md).

## Checks

- Before every commit, run `mise exec -- make check` and `mise exec -- make check-all`. A change to
  documents only runs them too, because tests read documents such as `docs/kafka/compatibility.md`.
- `make check-all` needs the three local stores. Run `tools/test-stores.sh start` first and set
  `DYNAMO_ENDPOINT`, `POSTGRES_URL` and `S3_ENDPOINT` to the addresses in the `Makefile`. Without
  them, the tests that need a store skip themselves and pass.
- These checks are heavy builds. Before the first run in a session, ask which machine runs them.
  Do not assume the machine you are on.
- CI runs `make check-all` on every push that a person makes, on any branch. It runs on the
  project's own machine, so a run can wait in a queue.
- The slower gates are the `sim-*` and `compat-*` targets in the `Makefile`. All of them run each
  night on `main`. On a pull request, the owner comments `/run-all`, and `tools/pick-gates.sh`
  picks the gates that the changed files can affect.
- [mise](https://mise.jdx.dev) installs the tools. The one-time setup is under Development in the
  README.

## What decides right and wrong

- The reference is Apache Kafka 3.9.1. A test asserts what Kafka 3.9.1 does, and
  `make compat-reference` runs the suites against it.
- `reference.pass` lists the tests that pass on Kafka 3.9.1. `tests.allow` lists those that also
  pass on MDS. For the conformance suite that file is `tests/kafka-conformance/manifester.allow`.
- `docs/kafka/compatibility.md` says what MDS serves, API by API. Tests read it, so change it
  together with the code.
- For the metadata store, Pulicat, the design and its decisions are in
  `docs/pulicat/design-principles.md`.

## Hard limits

Never do these, and never offer one as an option.

- Do not remove a name from an allow-list. `make check` fails when a change does.
- Do not loosen a test or raise a budget in `tools/loc-budget.txt` to make a check pass. Stop and
  report what failed.
- Do not change a numbered decision on your own. When the work needs a different decision, stop and
  report the options. An approved change is added as a dated amendment, and the old text stays.
- Do not merge a pull request, mark one ready for review or push to `main`. A person does that.

## How work runs

- Work runs as numbered experiments with checkpoints, as
  [How we work](docs/pulicat/experiments.md#how-we-work) describes. Types and signatures are
  reviewed before any logic is built on them. A test fails before the code that makes it pass.
- Stop at every checkpoint and at every difference from the plan, even when the next step looks
  obvious. Show the evidence as a command and its output, then wait for an answer.
- The skills in `.claude/skills/` hold the steps. They are `experiment-plan`, `run-experiment`,
  `session-handoff`, `bug-hunt-handoff`, `gates-before-code`, `design-session`, `gate-ladder` and
  `mine-sessions`.

## Code

- Read [conventions.md](docs/kafka/conventions.md) before you change code.
- Write no decision, experiment or issue number in code or in a comment. Say the rule in words.
- `make check` also checks the direction of crate dependencies (`tools/check-deps.sh`), module
  cycles in `pulicat/core` (`tools/check-module-cycles.sh`) and each system's line count against
  its budget (`tools/loc.sh`).
- Mark code that is not built yet with `unimplemented!(` for a call that nothing makes, or with
  `not_built(` for a path that a running server can reach. `tools/not-built.sh` lists both.

## Git

- `main` takes pull requests only.
- Name an experiment's branch like `exp/E18-jobs`. Name other branches `fix/`, `feat/`, `perf/`,
  `docs/`, `ci/` or `chore/` and a short name.
- Make one commit per checkpoint, and only after it is approved.
- Title a pull request with what the code now does, for example "Set TCP_NODELAY on Pulicat's
  client connections".

## Where things live

| What | Where |
|---|---|
| The order of work, and where things stand | `docs/kafka/plan.md` |
| Kafka decisions, numbered K | `docs/kafka/decisions.md` |
| Broker design | `docs/kafka/design.md`, `docs/kafka/groups.md` |
| Pulicat design and decisions, numbered D | `docs/pulicat/design-principles.md` |
| Pulicat experiments | `docs/pulicat/experiments.md` |
| What MDS serves | `docs/kafka/compatibility.md` |
| Suites, allow-lists and findings | `tools/compat/README.md` |
| Metrics and alarms | `docs/pulicat/operations.md` |

The repository has no folder for progress notes or for the starter of the next session. Ask where
to save one.
