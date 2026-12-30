---
name: gate-ladder
description: Decide which checks run before a commit, on every push, at the end of a pull request and nightly, from measured times, and prove that a green result means the checks really ran. Use whenever the user asks what to run per commit or before merging, says the tests, the hooks or CI are too slow, wants to skip checks that a change cannot affect, sets up or changes CI or a self-hosted runner, adds a check that needs a place to run, doubts a green run, finds tests that skipped themselves, or hits a flaky test, even if they never say "gate" or "ladder".
---

# Gate ladder

Decide which check runs at which moment, and make sure that green means the checks really ran. A check is any command that can fail the build, such as tests, lint, a simulation or a size limit. A rung is a moment when checks run.

Measure and propose first. Change no workflow, hook or script before I say go. If I came with a doubtful green run or a flaky test, start at that section.

## Measure first

- Read the rules file, `CLAUDE.md` or `AGENTS.md`, for the check commands and for where heavy work may run.
- List every check. Look at the build targets, the scripts, the CI workflows, the hooks and the suites that someone runs by hand.
- Take the times from the logs of real runs. With no log, run the check once where the rules file allows it. Keep the wait for a machine apart from the run.
- Find the checks that nothing runs, and run each one on `main`. It may have been red for weeks.
- Write down which tests a check repeats from another one, and what it leaves out, such as faults that are switched off, lowered counts and tests that skip. A green run says nothing about what it leaves out.

Show me one table.

| Check | Covers | Runs today | Wait | Run | Leaves out |
|---|---|---|---|---|---|
| `make check` | format, lint, unit tests | before a commit | none | 1 min | nothing |
| `make full` | `make check` and the database tests | every push | 4 min | 6 min | 31 database tests skip |
| `make sim` | the queue under 1,000 random schedules | by hand | none | 22 min | worker crashes are off |
| `make e2e` | the client against a real server | never, and red on `main` | none | 9 min | nothing |

## Put each check on a rung

| Rung | What belongs there |
|---|---|
| Before every commit | The fast check, even when CI runs everything. |
| Every push | Every test that fits in a few minutes, with the services it needs. |
| End of a pull request | The long checks that this change can affect, run once, after the review comments are answered. |
| Nightly on `main` | Everything, with no skipping. |

- Every check is in the nightly run, and none lives outside the rungs. A check that nothing runs goes red without anyone seeing it. A new check gets its rung in the change that adds it.
- A check that is too slow for its rung gets bypassed. A commit hook of 8 to 10 minutes ends in `--no-verify`. Move the check down a rung and tell me how much later it would then find a fault.
- Never drop, shorten or loosen a check without asking me.
- Name the place where the nightly result shows up and who reads it. If the last one failed, tell me that first.

Show me the ladder with the time at each rung, today and afterwards, and what would be found later than today. Then ask one question, with your recommendation first.

## Pick the checks at the end of a pull request

Copy `scripts/pick-checks.sh` into the repo, because CI and my teammates need it there. Write its table beside it.

```
check full   every test, with a real database
check sim    the queue under 1,000 random schedules
check e2e    the client against a real server

path docs/api-limits.md   full
path docs/*               none
path server/*             full sim e2e
path client/*             full e2e
```

On a branch that changes `client/send.py`, after `full` passed on the push, `PASSED=full tools/pick-checks.sh tools/checks.txt origin/main` prints this.

```
skip full: it already passed on this commit
skip sim: no changed file can affect the queue under 1,000 random schedules
run e2e: client/send.py changed
```

- Write a path line only for a dependency that you looked up in the code or the build files.
- Leave lock files, build files and CI files out of the table. A file that no line matches runs every check.
- A change to documents only may skip checks, unless a test reads the document. Search the tests for document names, and put those documents above the general line.
- Before CI uses the table, run it on several merged pull requests and show me what it picks.
- Show the picks with their reasons on the page of the run. The nightly run uses the same table, with `all` in place of the branch.

## Prove that a passing check ran

- A test that needs a service must fail when the service is missing. It must not skip. The command that runs such tests starts the service, and stops with an error if the service does not answer. Stop the service once on purpose and see the check go red.
- Do not go by the number of passes. A test that skips itself can count as passed, so the total is the same with the service and without it. Compare the durations, or the number of skipped tests, with a run where the service was really there. A storage test that ends in 0.03 s never reached the store. With the store running it takes seconds.
- A check that cannot do its work must fail too, for example when it needs the git history and runs on a copy without one.
- When passes turn out to be skips, correct what you told me earlier and name what was never tested.

## What counts as green

- A result belongs to one commit or one recorded tree, so name it. It is not green for a commit that holds a different tree.
- Do not call a result green while a patch, a setting or a data file behind it is not committed and pushed.
- Run on a clean copy. In a shared checkout, another session's half-written edits get into the run.
- A check that was cancelled, still waits in the queue or had no machine is "not run". Report it that way, with the reason.
- Read the exit code of the check itself. After a pipe you see the exit code of the last command.

## A flaky test

- A flaky test is a fault to explain. Do not rerun it until it passes. If a check passed on the second run, report both runs.
- Run it many times on the branch and on `main`, on the same machine and in the way the check runs it. Give me both counts, such as "9 of 200 failed on the branch, 8 of 200 on `main`". If that takes more than a few minutes, ask me first.
- Look for names that parallel tests share, and for setup that the test does not wait for. "It fails only under load" is not a cause.
- The same rate on `main` means that the branch did not cause it. Draft an issue with the counts and the cause, or with "cause unknown".
- It keeps its rung until I decide otherwise. A test that I take off a rung goes on a list with its pass rate and the reason.

## A runner on our own machine

On a public repository, a stranger's pull request could run code on that machine. Before the runner is connected, settle every point in `references/own-runner.md` with me. The two main ones are which events may start a run and who may ask for one.

## Write the ladder into the rules file

My teammates cannot see this chat. Put the ladder under "Checks" in the rules file, in place of older lines about the same commands.

```
## Checks

| When | Runs | Time |
|---|---|---|
| Before every commit | `make check` | 1 min |
| Every push | `make full`, with a real database | 6 min |
| End of a pull request | what `tools/pick-checks.sh tools/checks.txt origin/main` picks | up to 31 min |
| Nightly on `main` | everything | 37 min |

- A change to documents only skips every check, but `docs/api-limits.md` needs `make full`, because a test reads it.
- Heavy checks run on: `<machine or CI>`
- Nightly result: `<where it shows up, and who reads it>`
- Flaky tests: `<name, pass rate, issue>`
- Nobody drops, shortens or loosens a check without asking `<person>`.
```
