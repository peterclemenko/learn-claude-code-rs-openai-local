# Worktree Task Isolation

The `s18_worktree_task_isolation` lane model binds an `s17` worker and leased task
attempt to one git worktree. The `naive`, `mqtt`, `nats`, and `a2a`
`TeamMessageSystem` backends do not change the lane protocol.

## Lane lifecycle

1. `worktree_create` creates a lane under the canonical lane root and an
   `lane/<name>` git branch.
2. `worktree_enter` verifies task, lane, worker, binding epoch, and attempt.
3. `worktree_run` is allowed only for the active bound worker and attempt.
4. `worktree_closeout` closes the lane. Removal is separate from closeout.
5. `worktree_events` returns bounded lifecycle events.

## Closeout rules

- Closeout rejects stale owner, epoch, attempt, lane, or task bindings.
- Closeout refuses removal while a lane is `Running`.
- Dirty lanes are retained as `DirtyRetained` when `remove=true`, `force=false`.
- `remove=true, force=true` requires `PermissionManager` approval and is blocked
  by plan or strict permission modes.
- Root-workspace fallback is disabled unless the manager policy explicitly enables
  it. `sub_agent(prompt, task_id, worktree)` never silently falls back.

## Persistence

The lane index and authoritative append-only event log are below the lane root:

- `.worktree/index.ron`
- `events.ronl` (one RON event per line; never truncated or rewritten)
- `.worktree/index.lock`

Index writes use atomic temporary-file rename under the cross-process lock. Event
records are appended and flushed under that same lock before advancing the
persisted event cursor in the index.

## Event and RON schema

`WorktreeRecord` fields are `name`, `path`, `branch`, `task_id`, `attempt`,
`status`, `last_entered_at`, `last_command_preview`, `closeout`,
`active_worker`, `active_epoch`, and `lease_expires_at`.

Lifecycle hooks are emitted for create, enter, run, closeout, quarantine,
dirty retention, and failure.

An optional HookDispatcher subscriber forwards only safe lifecycle summaries
through the active team transport. It is disabled by default in
`config/worktree_bridge.ron`. The local event log remains authoritative; bridge
publishing uses bounded timeouts, a drop-oldest queue, and bounded retries.
Bridged TOON contains only host/team/task identity, attempt, epoch, state,
outcome, trace ID, and correlation ID. Paths, command output, and diffs are
never included.

## OpenTelemetry attributes

Worktree spans use `worktree.lane`, `task.id`, `task.attempt`, `worker.id`,
`worktree.branch`, `worktree.state`, `worktree.outcome`, and
`worktree.duration_ms`. Tool and hook work remains tracing/OTel-only; worktree
code emits no stdout or stderr.

Bridge spans add `bridge.outcome`, `bridge.transport`, and
`bridge.dropped_count`.
