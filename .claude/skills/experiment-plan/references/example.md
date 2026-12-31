# Example of one experiment section

This is a filled section for a made-up reporting service. Copy the shape, not the content.

## Status

| Experiment | Checkpoints | State |
|---|---|---|
| E3. Saved report filters | C3-0, C3a, C3b | done, merged |
| E4. Export a report as CSV | C4-0, C4a, C4b, C4c | planned |
| E5. Scheduled exports by email | | one line only |

## E4. Export a report as CSV

**Goal.** A signed-in user downloads any saved report as a CSV file that opens correctly in a spreadsheet.

**Scope.**
- In: one endpoint, `GET /reports/{id}/export.csv`. Columns in the order the report shows them. Rows streamed, so a large report does not sit in memory.
- Out: Excel files. Exports by email, which is E5. Choosing columns. Reports the user cannot already view.

**What decides it is right.**
- 14 cases in `tests/export/cases/`, each an input report and the exact bytes expected. The quoting cases come from RFC 4180, sections 2.5 to 2.7.
- The three existing permission tests for viewing a report must also pass for the export.
- No judge exists yet for memory use. C4b builds one and shows it failing first.

**Rules that must hold.**
1. A cell that contains a comma, a quote or a line break comes back unchanged when the file is parsed. Shown to fail by removing the quoting of line breaks.
2. A user who cannot view a report gets 404 for its export, never the data. Shown to fail by skipping the permission check.
3. Memory in use stays under 50 MB for a report of one million rows. Shown to fail by collecting the rows in a list first.

**Ask-first limits.**
- More than 390 lines added, which is 130% of the budget.
- The full check takes longer than 4 minutes. It takes 2 minutes 40 seconds today.
- Decision 12, that reports are read through the reporting replica, would have to change.
- Any existing test would have to be loosened.

**Checkpoints.**
- **C4-0. Interfaces and worked examples.** The endpoint's signature, the row source it reads from, and a table of 8 example reports with the exact text each one exports to. No logic.
- **C4a. Encoding.** The 14 cases go red, then green.
- **C4b. Streaming.** The memory judge is written and fails, then passes.
- **C4c. Permissions and the endpoint.** The three permission tests run against the export.

**Size budget.** 300 lines added. C4a 120, C4b 100, C4c 80. E3 was planned at 200 and took 260, a ratio of 1.3, so the first count of 230 became 300.

**Open questions.**
1. Should the file begin with a byte order mark? I recommend yes. Excel reads UTF-8 wrongly without one, and it costs three bytes. Other parsers accept it.

**Outcome, added when E4 ended.**
- Works: all 14 cases pass, and the three permission tests pass against the export. Memory peaked at 31 MB on one million rows.
- Found by the tests: dates exported in the server's time zone. Found by reading the diff: the stream was not closed when the client went away. Outside review: none.
- Changed from the plan: the row source moved to a cursor, because the replica closes idle connections after 30 seconds.
- Known limits: a report over 5 million rows times out at the proxy. Left unbuilt: column choice.
- Size: 342 lines against 300. I approved the extra 42 at C4b.
