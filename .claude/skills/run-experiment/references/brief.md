# Brief for a subagent that builds one checkpoint

Fill every line. The subagent has not seen this chat, so the brief must stand alone. Point at files instead of pasting them.

```
Goal: <the experiment's goal in one sentence, then this checkpoint's part of it>.

Your scope is checkpoint <id>. Stop there and report. Leave your changes uncommitted.
Do not commit, stash, reset, push or switch branches.

Read first
- <the plan section and the decisions it names>
- <the approved worked examples>
- <the rules file>
- <the files you will change>

Hard rules
- <the repo's hard limits, copied from the rules file>
- If the design is unclear, wrong, or costs more than the plan says, stop and report the options.
  Do not pick one quietly.
- Do not weaken or delete a test to make it pass.
- Stay inside these paths: <paths>. A one-line fix that the compiler needs elsewhere is fine. Name it
  in your report.
- No decision, plan or ticket ids in code or comments.
- Stop and report before your change passes <n> lines.
- Builds and tests run <where, and how>.

Work
1. Red. Write these tests from the approved examples: <tests>. Run them and save the failing output.
2. Green. Make them pass.

Success criteria, each shown with real command output
- <criterion>

Report
- the files you changed, with line counts
- each command you ran and its exit code
- every choice you made that the plan does not fix
- anything in the plan that does not fit the code
- for each claim, whether you checked it and how, or inferred it
```

When the user is away, add this line: "The owner cannot answer. Where the brief leaves a choice open, take the smaller and plainer option and name it in your report. Put anything you loosened in a test at the top."

When several subagents share one checkout, give each its own paths and let only one of them run the checks at a time.
