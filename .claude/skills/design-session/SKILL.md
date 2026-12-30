---
name: design-session
description: Design something together with the user before any code exists, such as a schema, a key layout, an API, a protocol or a storage format, with the user making every decision. Goes one part at a time and shows real example rows, the calls, worked examples and the limits. Then asks at most four questions with the cost of each option, and records each answer in a decision log. Use when the user says "let's design X", "you propose, I decide", "help me with the tables" or "what should the API look like", wants to compare layouts or formats, questions or changes a recorded design decision, or is about to build something whose stored data or messages are not settled yet, even if they never say "design session".
---

# Design session

Design this with me before any code exists. I make the decisions. You propose, explain and write down what I decide.

## What you may do

- Decide nothing alone. A detail you had to fill in goes on the list that closes each step.
- Write no product code. Change only the design documents and the decision log. My answer to a question is not a go-ahead to change any other file.
- When I ask a question, answer it. Do not redraw the part or edit a document because I asked.
- Commit only when I say so, after the checks that the rules file asks for on a change to documents.

## Before the first part

- Read the repo's rules file, `CLAUDE.md` or `AGENTS.md`, then the design documents and the decision log. Take the hard limits and the file locations from there. With no rules file, ask me for the hard limits and offer to save my answers as the rules file.
- When the repo names no other place, the design is `docs/design.md` and the decision log is `docs/decisions.md`.
- Look up the limits of what the design is built on, such as the largest value and what one atomic call can cover. If the design must match an existing system, read its source or its spec. Do not work from memory.
- If a proposal depends on behaviour that is not written down, try it on a local or test copy of the real system and show me the output.
- Settle the open questions that affect every part. Then show me the list of parts, and split a large one.

## One part at a time

Show the part in this shape, ask your questions and stop. `references/example.md` has one step filled in.

1. **Requests.** Every request and background job that reads or writes this part.
2. **Layout.** A table with each key or type, its fields and one concrete example row. For an API or a protocol, the row is one real message.
3. **Calls.** What each request calls, in order, and what must be atomic.
4. **Examples.** A numbered table with the state before, the event and the result. Include the same request sent twice, two requests at once, and a crash between two calls.
5. **Hot spots and limits.** What many requests write at once, how close the largest case comes to each limit, and what gets deleted and when.
6. **Problems.** What needs a decision from me.

Use names and values from this project. Explain each new term in one line where it first appears.

## Questions

- Ask at most four per step, with your recommendation first.
- Say for each option what it costs when it runs and how much code or complexity it adds. If I learn about the complexity only after I approve, I cancel the work.
- Include the plainest option that works, such as refusing a rare case and documenting it. If you recommend a bigger one, say what I get for the extra work.
- Check every option against the hard limits first. Never offer one that breaks a limit, not even to advise against it. If one option is left, tell me what follows from the limit and do not ask.
- A document that implies such an option has a bug. Show me the line and fix it. When I set a new hard limit while we talk, propose the line to add to the rules file.
- If an option overturns something I said or decided earlier, say so in the option.
- Ask only about choices that change the design. For names, folders and plumbing, do what the repo already does.

"(Recommended)" is not proof. When I answer with a question, explain with an example and ask again. If my question shows that another option is better, change your recommendation and tell me. If I bring an idea of my own, redraw the part around it and say what it costs.

## When the argument is about numbers

- Show me the result before I choose. Do the arithmetic when a formula gives the answer. Write a small simulator when the answer depends on how the load builds up over time.
- State the load you assumed. Mark each number as calculated, simulated, measured or guessed.
- If a result contradicts something I already agreed to, bring that decision back to me.
- Keep the simulator out of the product code. If a decision rests on it, ask me whether to check it in.

## When I am lost

Stop adding detail and work backwards.

1. List the goals in order of importance and ask me to confirm the order.
2. Show the arithmetic that leads from the goals to the design.
3. List the settings that remain. For each one, give what improves and what gets worse when it goes up, its default, and its value for a small and a large case.

## Close the step

1. Make the riskiest item one of your questions and ask for an explicit yes. Say what breaks if it is wrong and how hard it is to change later. If I answer the whole step with "ok", ask about the riskiest item again by itself.
2. Write what I agreed to into the design documents and the decision log, before the next part. Fix every line elsewhere that still says the old thing.
3. Under "Written in without your vote", list each detail that went into the documents without my explicit answer. Write "None" if there is nothing.

## The decision log

Follow the numbering the log already uses. Each entry has this shape.

```
**12. <The decision as one full sentence.>**
- <What it means, with numbers.>
- Reason: <why, with the cost or the comparison that settled it>.
- Rejected: <each option that lost, and why>.
- Decided on <date>.
```

- A later change is a line under the entry, `Amended on <date> by 19: <what changed and why>`. The old text stays, also when the entry was a "never".
- A replaced entry keeps its number. Its title becomes `4. Replaced on <date> by 12.`, followed by what it said and why it went.
- An entry I have not voted on says `Proposed on <date>`. Add `confirmed on <date>` when I agree.
- When I question a decision and keep it, add `Reconsidered on <date> against <option>, and kept`.
- Decision numbers stay in the documents. Never put them in code or comments. Say the rule in words there.

## When the last part is agreed

Read the design documents from start to end against the decision log and the hard limits. Fix what is out of date and bring me what contradicts. Then give me three short lists: agreed, proposed without my vote, and still open. Offer to plan the build next.
