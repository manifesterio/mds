# Project rules

Save this file as `CLAUDE.md` at the root of the repo and fill in each line. Delete a line that does not apply.

## Checks

- Fast check, before every commit: `<command>`
- Full check, before a pull request is ready: `<command>`
- A change to documents only may skip: `<which checks>`, unless a test reads the document.
- Heavy builds and tests run on: `<this machine, a named build machine, or CI>`

## What decides right and wrong

- Reference: `<the spec, the system and version, or the old behaviour we must match>`

## Hard limits

Things never to do, and never to offer as an option.

- `<limit>`

## Code

- No decision, plan or ticket ids in code or comments. Say the rule in words.
- `<style, allowed dependencies, size limits>`

## Git

- Work on `exp/<id>-<name>` branches. `main` takes pull requests only.
- Commit and push as: `<account>`
- May merge or mark a pull request ready: `<person>`

## Where things live

- Plan: `docs/plan.md`
- Design: `docs/design.md`
- Decisions: `docs/decisions.md`
- Progress notes: `docs/progress/`
- Handoffs: `docs/handoff/`
