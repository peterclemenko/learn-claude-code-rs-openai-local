# Worktree isolation tools

These tools bind leased tasks and `s17` workers to git worktree lanes:

- `worktree_create`: create a lane.
- `worktree_list`: list lanes.
- `worktree_enter`: bind task, worker, epoch, and attempt.
- `worktree_status`: inspect one lane.
- `worktree_run`: run a process in an active lane.
- `worktree_closeout`: close and optionally remove a lane.
- `worktree_events`: read bounded lifecycle events.

Inputs accept JSON objects or compact TOON rows. Mutation tools require
permission approval; plan and strict modes block mutations. Force removal of a
dirty lane additionally requires an allowed `worktree_closeout` permission.

Tool signatures are advertised as TOON signatures without JSON Schema.

Result fields use bounded TOON tables in tool messages. The lane index persists
as RON with atomic writes and cross-process lockfile guards; the append-only
`events.ronl` file is authoritative. Optional fleet summaries are configured in
`config/worktree_bridge.ron` and disabled by default. Broker failures are retried
asynchronously and never gate local mutations.
