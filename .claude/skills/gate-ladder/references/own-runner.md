# A runner on our own machine, for a public repository

Settle each point before the runner is connected. Check the CI product's current documentation for the exact settings.

## Which events may start a run

- A push, the schedule, or a request by a named account. A pull request event starts none, because a stranger can open a pull request.
- A push needs write access, and apps and bots can have that too. List them, and let none of their pushes start a run.
- Every run from an outside contributor waits for approval, not only the first one.

## Who may ask for the long checks

- Only the accounts that I name, both by a comment and with the button on the web page. Without this limit, everyone with write access can press the button.
- Compare the account id. A login can be renamed.
- For a pull request from a fork, the request names the full hash of the commit that was read. The fork's owner can push at any moment, and two commits with the same short hash can be made in seconds.
- If the head is no longer that commit, start nothing and answer with the line to use.

## What a run can reach

- For a requested run, the workflow, the script and its table come from the default branch. Only the names of the changed files come from the pull request.
- The runner works in a virtual machine or a container, as a user with no admin rights, with no way into the rest of the network.
- The job has a read-only token and no secrets. A step that must write to the pull request runs on the CI provider's machine, not on ours.
- The public log shows no names, addresses or local paths. Read one log to check.

## Before the workflow is merged

- Have an agent that did not write the workflow look for ways around these points. Tell it which accounts and apps have write access.
- Test the request with a wrong account, an old commit, a short hash and a fork.
- Say what can only be tested after the merge, such as a comment that starts a workflow from the default branch.
