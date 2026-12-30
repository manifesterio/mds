---
name: experiment-plan
description: Plan a feature, rewrite or migration as numbered experiments before any code is written. Each experiment adds one behaviour and has a goal, a scope, the tests that decide it is right, limits that force a question, a size budget and named checkpoints where work stops for the user. Use when the user asks to plan work, to break work into steps or experiments, says earlier work drifted from what they wanted, or is about to start anything larger than one sitting, even if they never say "experiment". Also use to close an experiment with its outcome and to size the next one.
---

# Experiment plan

Plan this work as experiments, so I can steer it while it is being built and not after. Write the plan and nothing else. I approve it before any product code is written.

## Before you plan

- Read the repo's rules file, `CLAUDE.md` or `AGENTS.md`, and the plan file and decision log if they exist. Take the check commands, the hard limits and the file locations from there.
- With no rules file, ask me for the facts in `assets/project-rules.md` and offer to save my answers as the rules file. My teammates cannot see my memory notes, so the rules have to live in the repo.
- When the repo names no other place, the plan is `docs/plan.md` and the decision log is `docs/decisions.md`.
- While we plan, my answers shape the plan. They are not commands to run. Change the plan file and the decision log and nothing else.
- Make the edit where the rules file says changes go, such as a branch when `main` takes pull requests only. Commit nothing until I approve the plan.
- When the plan depends on an open choice, ask me. Ask at most four questions at a time, with your recommendation first and the cost of each option. If I answer with a question, explain with an example and ask again.
- Record each answer in the decision log as one dated sentence with its reason. When a decision changes later, add a dated line under it and keep the old text.
- Never offer an option that breaks a hard limit.

## Cut the work into experiments

- An experiment adds one behaviour that someone outside the code can observe. "Cleaner code" is not an experiment. A refactor belongs inside the experiment whose behaviour needs it.
- Order the experiments so that each one leaves the system working.
- Write only the next experiment in full. Give each later one a single line. A detailed plan written early is out of date when its turn comes.

## The section for one experiment

Use these headings in this order. `references/example.md` shows one filled in.

- **Goal.** What works afterwards that does not work now, in one or two sentences.
- **Scope.** In, then Out. Out names the nearest things I might expect and will not get.
- **What decides it is right.** The named tests or cases this experiment turns on, and where their expected results come from, such as a spec, an existing system or the old behaviour. If no such judge exists yet, the first logic checkpoint builds it and shows it failing.
- **Rules that must hold.** A short numbered list. For each rule, say how its check will be shown to fail once, by breaking the code on purpose.
- **Ask-first limits.** Numbers that stop the work and bring a question to me. Use size over the budget by a stated margin, a check slower than a stated time, a recorded decision that would have to change, and a test that would have to be loosened.
- **Checkpoints.** Named stops. The first is always interfaces and worked examples with no logic. It holds the signatures and a table of real calls, what is stored afterwards and what comes back. Each later checkpoint names the behaviour it adds and the tests that go red, then green.
- **Size budget.** Lines added, split by checkpoint. Estimate from what the last experiment really took and show the ratio you used. With no earlier experiment, say that the number is a guess.
- **Open questions.** What I still have to decide, with your recommendation.

Keep a status table at the top of the plan file with one row per experiment.

## Then stop

Show me the section and ask whether to approve it, change it or drop it. List separately everything you wrote in without my explicit answer.

## When an experiment ends

Add an **Outcome** block under its section.

- What works now, in terms of the tests named in the section, with counts.
- What each kind of check found. Name the tests, the reading of the diff and any outside review separately.
- What changed from the plan, and why.
- Known limits, and what was left unbuilt.
- The real size against the budget.

Then update the status table and size the next experiment from these numbers. Do not raise a budget yourself. Bring me the number and ask.
