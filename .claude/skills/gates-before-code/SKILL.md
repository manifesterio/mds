---
name: gates-before-code
description: Build the tests that decide pass or fail before the product code, for work that must match something that already exists, such as a compatible API, a port or rewrite, a replacement service or a new storage backend. Writes the contract as a table that a test compares with the code, proves every test suite on the reference first, measures which tests are flaky, and keeps a list of the tests that must pass, which only grows. Use when the user wants compatibility, conformance or parity tests, a drop-in replacement, or a rewrite or migration that must behave like the old system, or asks what to do before the implementation starts, even if they never say "gate". Also use when a green run looks too good, when tests skip themselves, or before anyone changes an allow-list.
---

# Gates before code

Build what will judge this work before you build the work, and prove it on the thing we have to match. After that, a gate that fails on our system means a bug in our system, never a bug in the test. Write no product code until the gates run on the reference and I have seen the result.

This skill uses two names throughout. The ceiling is the list of tests that the reference passes. The allow-list is the list of tests that our system must pass, and it only grows.

## Start

- Read the repo's rules file, `CLAUDE.md` or `AGENTS.md`, the plan section and the decisions it names. Take the reference and its exact version, the check commands, the hard limits and where heavy runs may go from there. If a fact is missing, ask me once and add it there.
- The reference can be the real system, the old version of our service, recorded production traffic or a published test suite. Pin its version.
- Read facts such as operations, defaults and error codes from the running reference. Do not write them from memory.
- When the rules file names no other place, the contract is `docs/compatibility.md` and each suite lives in `tests/compat/<suite>/`.

## If nothing exists to compare with

Some behaviour is new and has no reference. Say so in the contract, and do not invent a ceiling for it. Its judge is a short list of rules that must always hold and a table of hand-made examples with real values. I approve both. For each rule, plant one bug that breaks it and see the check for that rule fail.

## 1. Write the contract as a table

Give each operation of the reference one row, including the ones we will not serve.

```
| Operation      | Versions | Served | Where we differ on purpose            |
|----------------|----------|--------|---------------------------------------|
| Read an object | v1, v2   | yes    | nothing                               |
| List by prefix | v2       | yes    | at most 500 names per page, not 1,000 |
| Lock an object | none     | no     | answers "not supported"               |
```

- Write a test that compares this table with the list of operations in the code and fails when only one of them changes. That list is the only product code you may write now.
- Run that test for a change to documents too, because the table is a document.
- A difference on purpose is written here and gets no test case.

## 2. Find or build the suites

- Look first for tests that others wrote against the reference, such as its own tests, its clients' tests and its command-line tools. Pin each suite by commit.
- Write your own cases for what those suites leave out, each as one call and its expected result. Assert only what the contract says we will match, so that every case can one day join the allow-list.
- If an outside suite needs a patch to reach our system, change how it connects and nothing that it asserts.
- Give each suite one run command with three modes. Run each test in its own process with a time limit, so that a hang or a crash costs one test.

| Mode | Runs | Fails when |
|---|---|---|
| `reference` | every test, on the reference | never, it records which names passed |
| `ceiling` | the names on the ceiling, on the reference | a name does not pass |
| `allow`, the default | the names on the allow-list, on our system | a name does not pass, reports no result, or is not on the ceiling |

A test that is missing, skipped or crashed has no result. Compare names, because a total can stay the same when tests skip themselves.

## 3. Prove the suites on the reference

- **Each test calls the system.** Point the suite at a closed port and expect every test to fail. For a library, use an empty stub. A test that still passes never reached the system. Drop it, or list it apart and leave it out of every count.
- **Each expectation can fail.** Change a few expected values to wrong ones, see those tests fail on them, and put the values back.
- **Each pass did its work.** Count the skips and look at the times. A storage test that takes 0.03 s instead of 6 s did not reach the storage.

## 4. Measure flakiness

- First exclude the tests that cannot run here, each with its reason. Waiting for them to time out can take most of a run.
- Run each full suite five times on the reference, on a machine that does nothing else. A test enters the ceiling only if it passed every run.
- Look for the cause of every result that changes between runs. It can be our own patch, a missing wait or a busy machine.
- A test that stays flaky goes in `excluded.txt` with its pass rate, such as 3 of 5. Keep it off the ceiling and the allow-list.

## 5. Keep three lists per suite

Use plain text files with one test name per line.

| File | Holds | Rule |
|---|---|---|
| `reference.pass` | the ceiling | comes from the measured runs, never from an edit by hand |
| `tests.allow` | the allow-list | starts empty, only grows, and holds only names from the ceiling |
| `excluded.txt` | the tests we leave out | each name has a reason |

- Write a `FINDINGS.md` beside them. It says how to run the suite, what passes, why the rest fails, what we patched and what the flakiness runs showed.
- Copy `scripts/check-allow-lists.sh` into the repo. It fails when a change removes a name from an allow-list. Call it from the check command that runs before every commit, with the pattern in quotes, as in `check-allow-lists.sh 'tests/compat/*/tests.allow'`. A gate outside that command can stay red without anyone noticing.
- The script also fails when it finds no git history, for example in a shallow clone or in a copy without `.git`. Give CI the full history. Pass `--skip-without-history` only where the same check also runs somewhere else, and tell me where.
- Never take a name off an allow-list. If an allowed test looks wrong or turns flaky, stop and ask me.

## 6. Show me, then stop

```
| Suite        | Tests | Passed 5 of 5 | Flaky | Excluded | Never reach the system | One run |
|--------------|-------|---------------|-------|----------|------------------------|---------|
| Our cases    | 60    | 60            | 0     | 0        | 0                      | 2 min   |
| Client tests | 140   | 96            | 2     | 30       | 12                     | 15 min  |
```

Under the table, list what no suite reaches, the behaviour that has no reference, and the choices you made without my explicit answer. Then ask whether to start the product code.

## When the product code starts

- Each piece of work names the tests it will turn on, in its plan section. It is done when those names are on the allow-list and pass.
- A test joins the allow-list after it passed three times in a row on our system, at least once from a fresh state.
- When an allowed test fails, run it on the reference. If it passes there, the bug is ours. Do not loosen the test, and never take an expected value from the output of our own system.
- Every commit runs the allow-lists only, so that the check stays fast enough that nobody skips it. Run the full suites on the reference for a new version of the reference and before a big release.
- Run the allow-lists on the system as we ship it, with its real storage. If a part is replaced or switched off for the run, say so in the report.
