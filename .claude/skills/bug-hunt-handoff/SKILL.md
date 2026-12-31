---
name: bug-hunt-handoff
description: Set up and close an outside bug hunt on code that was just written. Writes the brief for a separate session that attacks the code in its own copy and fixes nothing, and later turns that session's findings into decisions, fixes and issues so that none is lost. Use when the user wants fresh eyes, an adversarial review, or a correctness or model-checking hunt on a branch or commit, asks for the starter prompt of a hunt session, or points at a findings report and asks what to do with it. Use before merging any change where a missed bug loses or corrupts data.
---

# Bug hunt handoff

Have the code attacked by a session that did not write it, and make sure nothing it finds gets lost. The session that wrote the code knows where to aim. The hunting session works in its own copy and fixes nothing. Keep the two apart.

There are three moments. Do the one that fits.

## 1. You wrote the code, so write the hunter's brief

Write a prompt that I can paste into a new session. Fill it from the code, the tests and the plan, not from memory.

```
Find correctness bugs in <what>, at commit <full hash>. The change under study is <base>..<head>.
Method: <a model checker for concurrent or distributed logic, adversarial tests otherwise>.

SETUP
- Work only in a fresh clone: <the exact clone command and folder>. Check that it is at <hash>.
- Do not touch <the original checkout, its branch, its pull request, other sessions' folders>.
- Never commit to a shared branch, push, open a pull request or file an issue.

WHAT TO ATTACK, in order of interest
1. <a mechanism, put as a question, such as "can two workers both hold one job?">. Code: <files>
2. <the next one>
Read first: <design and decision sections>.

WHAT MUST HOLD
1. <a property in one sentence>
2. <include what must happen in the end, once faults stop>

ALREADY COVERED, so look elsewhere first
<what the tests check and how often, then where they are weak: paths that no test reaches,
checks proven only on hand-made cases, timings the tests never produce>

KNOWN AND ACCEPTED, do not report
- <an accepted behaviour, with the decision that accepted it>
- <open issues by id>

RULES
- A finding counts only with a failing test against the unchanged code, and a control test that passes.
- Fix nothing in the product code.
- For every check that comes back clean, show that it could have failed, for example by planting the bug.
- Builds and tests run <where>.

DELIVER
One file, FINDINGS.md. A table on top with finding, severity and test. Then, for each finding,
Property, Trace, Code, Output, Reach, and Why the existing tests missed it. Keep findings that you
could not reproduce in a separate list, each with the reason. End with what you checked and found
clean, within which bounds, and what you could not check.
```

- Take the commit hash from `git rev-parse`, not from memory.
- "Already covered" and "Known and accepted" are what only the author can supply. Without them the hunter reports what I already decided.
- Tell me that I start the hunt myself, in a new session. Do not run it in this checkout.

## 2. You are the hunter

Follow the brief, with three additions.

- Before you call a finding new, search the docs, the decision log, the open issues and earlier hunt reports.
- Check each counterexample against the real code before you report it. Often the model or the test is wrong and the code is right.
- Do not end while a finding exists only in a folder. Write a handoff for the session that owns the code. Begin it with "This is a report, not a request to fix". Give the rule that a fix must restore, and list what must not be "fixed".

## 3. Findings came back, so sort them before fixing anything

1. Read the code behind each finding and confirm the cause yourself. A report can be wrong about line numbers, about severity, and about whether the behaviour was already accepted.
2. Show me one table, then ask which findings to fix. Change no product code before I answer.

   | Finding | Now? | Why | Size | Cost of the fix at run time |
   |---|---|---|---|---|
   | F1, a late reply is applied twice | Fix now | acknowledged data is lost | small | none |
   | F3, memory passes its limit | Issue | the fix changes a recorded decision | half a day | one more read per call |
   | F4, a duplicate after a timeout | Drop | accepted in decision 6 | | |

3. Every finding ends in one of three ways. It is fixed, filed, or dropped with a reason. A finding that was not reproduced is filed with "no failing test yet", and writing that test is its first step.
4. For each fix, move the hunter's failing test into the normal test files under a plain name, with no tool name or finding id. See it fail before you write the fix, and keep that output for the report. Commit the test together with the fix, unless the rules file asks for the failing test as a commit of its own.
5. After a fix, ask whether the normal test suite could now catch this kind of bug without a hunt. If you add such a check, prove it by running it with the fix turned off.
6. If a finding touches a recorded decision, add a dated line to that decision. Do not rewrite it.
7. Draft each issue so that it stands alone. It says what goes wrong for a user, the scenario, the trigger, the impact and the reproduction, with no local paths or names. Ask me before you post anything public.
8. Give me the carry-over block for the next starter prompt, with one line per open issue.
