---
name: session-handoff
description: Hand work over to a later session. Writes the starter prompt for the next experiment or task from the repository's current state, brings the progress note up to date and lists what waits for the user. Use when the user asks for a starter prompt, says they will start a new session, asks whether to continue here or start fresh, wants to reuse an older starter prompt, or when an experiment or a long piece of work ends. Use it too when the context is filling up and the work must continue elsewhere.
---

# Session handoff

Hand this work to a session that has never seen this chat. Everything it needs must be in the repo or in the starter prompt. My memory notes and this conversation do not reach my teammates.

## Look before you write

Build the handoff from what is true now, never from an older prompt or from your memory of this chat.

- Run `git status`. Note the branch, the head commit, what is merged to `main` and which pull requests are open.
- Read the plan file and check that its status matches the code. Note every stale line.
- List the open issues and known faults, from the tracker or from the file the repo keeps them in.
- Read the rules file, `CLAUDE.md` or `AGENTS.md`. If I gave the same standing rule twice in this chat and it is not there, propose the line to add.
- Find working files in temporary folders that the next session will need, such as briefs, scripts and results. List them and ask me where each should go. Do not copy them into the repo unasked, because they can hold private text or keys.

Standing rules go in the rules file. State goes in the progress note. The starter carries neither in full.

## If I show you an older starter

Do not approve it from its wording. Check each statement against the repo and list what is out of date. Look at commands, file names, machines, status and missing carry-over. Then write a fresh one.

## The starter prompt

Write one starter, for the next piece of work only. Starters written several ahead go stale. Save it at `docs/handoff/<id>-starter.md`, unless the rules file names another place, and print it in the chat for me to paste.

```
Start <id>: <name>. This needs <previous work> on main, at <commit>.

State: <branch, head commit, what is merged, what is open>.

Read first: <the plan section>, <decisions by id or section>, <design sections>, the rules file,
and <the last progress note>.

First, before any code:
- <stale lines to fix in the plan, as a change of their own>
- <questions to settle, each with a recommendation>

Start at checkpoint 0, interfaces and worked examples for <what they cover>, and stop for my
approval. Then <the checkpoints>.

Carry over:
- <open issue id and one line on it>. Do not fix these unless I say so. Tell me if this work
  touches the same code.
- <a behaviour found last time that this work must know>

Known and accepted, not to change without my word:
- <behaviour, and the decision that accepted it>

Planned outside review: <for example, a bug hunt after checkpoint C3c and before C3d>.

Not authorised: merging, marking a pull request ready, pushing to main, <anything else>.

Special to this work: <one or two rules that are easy to get wrong here>.
```

- Name exact sections and ids under "Read first". "Read the docs" sends the next session through everything.
- Point at the rules file for standing rules. Repeat only what is special to this work.
- Leave out a heading that has nothing under it. Always keep "Not authorised".

## Update the progress note

Bring `docs/progress/<id>.md` up to date as the last act. It holds my decisions with dates, the commit of each checkpoint with its check results, what is still running, what I have not authorised and where the working files now live. Where you acted on your own reading of something I said loosely, mark it as your reading. Write a fact there only after you checked it against the repo.

## Close

Give me three short lists, in this order. Done. Waiting for me. Known gaps.

If I ask whether to continue here or start fresh, recommend a fresh session when the next work is a new experiment or when more than about half of the context is used.
