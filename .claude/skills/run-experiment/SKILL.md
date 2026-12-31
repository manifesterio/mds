---
name: run-experiment
description: Build one planned experiment checkpoint by checkpoint. Stops first at interfaces and worked examples with no logic. Then, for each checkpoint, writes failing tests, makes them pass, reads the diff, runs the checks on a recorded tree, reports, and asks before committing exactly that tree. Use when the user says "start E3", "run this experiment", "next checkpoint" or "keep going", asks to implement a planned step, or when a plan section with checkpoints exists for the work at hand. Also covers carrying on while the user is away.
---

# Run an experiment

Build this experiment so that I can stop it or turn it at every checkpoint. The plan section says what to build. This skill says how.

## Start

- Read the experiment's section in the plan file, the decisions it names, the repo's rules file and the last progress note. With no plan section, stop and offer to write one first.
- Take the check commands, the hard limits, where heavy work may run and who may merge from the rules file, `CLAUDE.md` or `AGENTS.md`. If a fact is missing, ask me once and add it there.
- Look at `git status` and the current branch before you touch anything. Work on `exp/<id>-<name>`, cut from `main`. Another session may share this checkout, so never switch away from uncommitted work that is not yours.
- If the plan's status lines are out of date, fix them first as a change of their own.
- Keep a progress note at `docs/progress/<id>.md`, unless the rules file names another place. It holds my decisions with dates, each checkpoint's result, what is running, and what I have not authorised.

## Checkpoint 0 is interfaces and worked examples

- Write signatures, types and stored formats only. Each body fails loudly with a plain message. Write no logic.
- Show me a table of worked examples with real values. Each row has the call, what is stored afterwards and what comes back. Include the awkward rows, such as the second call, the failure and the restart.
- Then stop and ask. A wrong design costs least to catch here, so do not hurry past it.
- The examples I approve become the tests of the later checkpoints, unchanged.

## Every later checkpoint

1. **Red.** Write the tests from the approved examples. Run them and see them fail on their assertions, not on an import or a compile error. Keep the output.
2. **Green.** Write the code until they pass. Change no test to get there. A test that looks wrong is a question for me.
3. **Read the whole diff yourself**, whoever wrote it. Look for what the tests cannot see.
4. **Show that each new check can fail.** For a new rule or guard, break the code on purpose once, see the check fail, then put the code back. Name each break in the report, with the check that caught it.
5. **Run the checks on the final tree.** Record the tree with `scripts/checked-tree.sh id` and note each command's real exit code. An exit code read through a pipe belongs to the last command in the pipe. A test that skipped did not pass, so count the skips and say why each one skipped.
6. **Report, then ask.** The report always comes before the question. Its format is below.
7. **Commit exactly the tree the checks ran on**, on the experiment branch, after I approve. Make one commit per checkpoint. `scripts/checked-tree.sh commit <id> <message-file>` commits only if the working tree still has that id. If the tree changed, run the checks again.

If you can start subagents, give each checkpoint to one with the brief in `references/brief.md`, and keep steps 3, 5, 6 and 7 for yourself. A subagent's "done" is a claim for you to check.

Leave the working tree alone while its checks run, and do not start the next checkpoint in it. Use the wait to read ahead or to write the report.

## The checkpoint report

```
E3 / C3b: retries after a failed attempt.   Nothing is committed.
Tree checked: 4f2a91c

| Check                     | Result                                  |
|---------------------------|-----------------------------------------|
| Red run, before the code  | 7 tests failed on their assertions      |
| make check                | exit 0: 212 passed, 0 failed, 0 skipped |
| Size                      | 184 lines added, budget 150             |

Works now: ...
Broken on purpose: holder check removed, 2 tests failed. Retry count ignored, 1 test failed.
Differs from what you approved: ...
Not run, and why: ...
Tests loosened or changed: ...
Left unbuilt: ...
```

Write "Nothing" or "None" where a line has nothing to say. Do not drop the line.

Then ask one question, with your recommendation first. Always offer these four choices.

- Approve and commit.
- Approve, and keep going through the remaining checkpoints.
- Hold, I want to look first.
- Change something.

## Stop and ask, even when told to keep going

- The result differs from what I approved.
- An ask-first limit in the plan is reached.
- A recorded decision would have to change.
- A check fails and you cannot say whether the code or the check is wrong.
- A test or a check would have to be loosened.

"Keep going" lets you commit each passing checkpoint to the experiment branch without asking. It never covers merging, marking a pull request ready, pushing to `main` or starting the next experiment.

## When I am away

If I say I am leaving, for sleep or a meeting, or that the session is yours:

- Say back in three lines what you will do, what you will not do and when you will stop.
- Where a choice is open, take the smaller and plainer option and add it to a list for me.
- Hold back only the work that depends on a question waiting for me.
- When I return, give me one brief. It says what is done and pushed, which checks ran on which tree, what did not run, what is still running, and a numbered list of things for me to look at. Loosened checks, second runs and the choices you made go at the top. After that the normal rules apply again.

## Rules that hold throughout

- No decision, plan or ticket ids in code or comments. Say the rule in words.
- Work left unbuilt gets a placeholder in the code with a plain message, not a line in a document. List the placeholders in every report.
- Extend the files and patterns that exist before you add a file, a layer or a dependency.
- A flaky test is a fault to explain. Do not rerun it until it passes.
- Answer my direct questions in a line or two. If I asked for a status board, keep it current and do not repeat it in the chat.

## After the last checkpoint

- Give me something to run myself, with the commands and what I should see.
- Add the outcome block to the plan section. It says what works, what each kind of check found, what changed from the plan, the known limits and the real size.
- Offer the two usual next steps, an outside bug hunt on this branch and the starter prompt for the next session.
