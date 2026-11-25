# Durable Task System

The task subsystem provides persistent, structured work tracking for the agent.
It follows the `s12_task_system` model: typed task records, durable storage,
owner and status tracking, dependency relationships, and focused task tools.
Task business rules live in the backend rather than in tools.

## Domain model

`TaskRecord` (also exported as `TaskItem`) stores an id, subject, description,
status, owner, priority, tags, string metadata, timestamps, and dependency
edges. Status values are `Pending`, `InProgress`, `Completed`, `Blocked`, and
`Cancelled`. `blocked_by` identifies prerequisite task ids; each prerequisite's
`blocks` list records the dependent task ids.

The `NaiveTaskSystem` backend rejects missing, duplicate, self-referential, and
cyclic dependencies. A task with unresolved `blocked_by` entries cannot move to
`InProgress`. Completing a task removes its id from dependent `blocked_by`
lists and returns dependents automatically released from `Blocked` to
`Pending`. Deleting a task removes its dependency references and releases
dependents whose final blocker was deleted. Reads and mutations operate against
the current in-memory snapshot; mutations serialize a complete RON snapshot to
a temporary file and atomically replace the store before publishing the new
snapshot.

The file backend is intended for one active process per storage directory. It
does not provide cross-process coordination or leases.

## Backend architecture

`TaskBackend` is the async, `Send + Sync` interface used by the agent and tools.
`TaskRegistry` maps backend identifiers to constructors and optional config
validators. The built-in identifiers are:

| Backend | Behavior |
| --- | --- |
| `naive_task_system` | Durable RON file store |
| `beads_ron` | RON-backed Beads-style issue graph with short IDs and a ready frontier |
| `noop` | Isolated backend; lists and reads no tasks and does not persist writes |

Add a custom backend by implementing `TaskBackend`, then register it before
agent initialization with `register_task_backend` or
`register_task_backend_with_validator`. A validator can strictly check
backend-specific `backend_options`. The configuration selects only a registered
identifier, so switching implementations does not alter agent or tool code.

### Beads RON backend

`BeadsRonTaskSystem` is an in-process `TaskBackend`; it does not invoke a CLI,
MCP server, or native database. It writes one deterministic, pretty-printed
`BeadGraphStore` to `storage_dir/store_file` using a temporary file and atomic
rename. BTree-backed records and edges keep RON output stable. Generated IDs
use the configured prefix plus a short hash; a caller may supply an ID through
`TaskCreateInput.id` or the task-create tool's `id` field.

Each bead carries its shared task fields plus a Beads status, issue type,
notes, and comments. Labels map to task tags, and priority is P0 through P4
(numeric or named metadata such as `critical`, `high`, `medium`, `low`, and
`trivial`); P0 sorts first. The default issue type is `task`; `bug`, `feature`,
`epic`, and `chore` are also accepted.

Blocking edges point from prerequisite to dependent. Parent-child edges
preserve hierarchy, and related edges are non-blocking associations. Directed
blocking and parent-child edges reject cycles. A blocker becomes resolved when
closed/completed; deferred/cancelled beads do not resolve dependencies.
Completing a blocker recalculates dependent statuses and automatically returns
dependency-blocked work to open when `auto_unblock` is true. The ready frontier
contains open work with no unresolved blocking edge, ordered by priority,
creation time, then ID. Context formatting emits TOON summary counts, a ready
table, and the task table. `ready_only_default` optionally makes an unfiltered
`task_list` return only the frontier.

Switch backends by changing only `backend` and backend-specific options in
`config/tasks.ron`:

1. Keep `storage_dir` pointing at the desired persistent task directory.
2. Set `backend: "beads_ron"` and optionally set `store_file`, `id_prefix`,
   `auto_unblock`, or `ready_only_default` in `backend_options`.
3. Restart the agent; the configured registry constructs Beads directly and
   the existing task tools and lifecycle hooks remain in place.
4. To switch back, set `backend: "naive_task_system"` and use its `file_name`
   option. The two formats are independent RON stores; switching backends does
   not migrate or overwrite the other backend's data.

## `config/tasks.ron`

The file is parsed with RON and rejects unknown top-level fields. Its schema is:

```ron
(
    backend: "naive_task_system",
    storage_dir: "../.local/tasks",
    list_limit: 100,
    backend_options: {},
)
```

`storage_dir` is resolved relative to the parent directory of the RON file.
When the file is absent, validated defaults select `naive_task_system`, use
`.local/tasks` relative to the current working directory, and cap task lists at
100 entries. `naive_task_system` accepts `backend_options.file_name`, which must be a plain
filename and defaults to `tasks.ron`. `beads_ron` accepts `store_file`
(`beads.ron`), `id_prefix` (`bd`), `auto_unblock` (`true`), and
`ready_only_default` (`false`). `noop` accepts no backend options. Custom
backends define their own accepted option keys in their registry validator.

## Tools and context

`task_create`, `task_get`, `task_list`, `task_update`, and `task_delete` are
registered through the same permission and hook dispatch path as other tools.
They accept JSON arguments or one-row TOON input. List and context output use a
TOON `tasks[N]{...}:` table and quote cell values using the shared TOON string
encoder. Dependency and tag lists are compact semicolon-separated values in
context; tool input arrays and metadata are JSON-encoded inside TOON cells.
For updates, JSON `null` clears owner or priority. In TOON, `~` clears those
fields and `-` leaves them unchanged.

On each agent turn, active (non-completed, non-cancelled) durable tasks are
loaded up to the configured list limit and injected into the system context as
TOON. The task tools use the same `PermissionManager` and `HookDispatcher` as
the existing tool registry. Mutating task operations default to Ask, while
read-only list/get and inspection operations default to Allow.

### Read-only inspection tools

The agent also registers `check_tasks` and `inspect_task` against the same
configured `Arc<dyn TaskBackend>`:

- `check_tasks` accepts one JSON object or a TOON row such as
  `check_tasks[1]{status,ready_only,owner,tag,label,query,limit}:`. Status
  aliases include `open`/`pending`, `closed`/`completed`, and
  `deferred`/`cancelled`; `all` leaves status unfiltered. `ready_only` selects
  pending tasks with no unresolved blockers. `tag` and `label` are equivalent
  exact-match filters, and `query` searches subject and description text.
- Its output is a TOON `task_query[1]{count,limit,max_limit,ready_only,limit_capped,message}:`
  summary followed by a `tasks[N]{id,status,priority,subject,blocker_count,owner,tags}:`
  table. Empty results include the explicit no-match message and an empty
  `tasks[0]` table. Requested limits are capped at the configured task list
  maximum, including for custom backends.
- `inspect_task` accepts JSON or `inspect_task[1]{id}:` and returns a one-row
  `task_detail` TOON table with the complete description, status, priority,
  issue type, owner, tags, dependency IDs, notes/comments, metadata, and
  timestamps. A missing ID is reported as a tool error rather than an empty
  or success-shaped result.

Both tools use the usual `ToolRegistry` path, including `PreToolUse` /
`PostToolUse` hooks and permission checks. They are classified as read-only
for Plan/strict mode and default to Allow in checked-in permissions; an
explicit permission override can still deny or prompt. Results are formatted
by the shared tools rather than a backend formatter, so their TOON schema is
consistent for `naive_task_system`, `beads_ron`, `noop`, and registered custom
backends. The `ready_only` filter is enforced by built-in backends and checked
again at the tool boundary for custom implementations.

## Lifecycle hooks

The configured backend is wrapped by a hook-aware adapter in the agent runtime.
Successful mutations dispatch `TaskCreated`, `TaskBlocked`, `TaskUpdated`,
`TaskStatusChanged`, `TaskCompleted`, `TaskUnblocked`, and `TaskDeleted` as
applicable. Backend failures dispatch the existing `Error` event. Lifecycle
notifications run after the backend operation: a hook's deny/error decision is
recorded but cannot roll back an already-persisted task change. This keeps hook
failures from turning committed writes into misleading failed operations.

Hook payloads use the existing `HookContext` fields. `tool_name` identifies the
task tool/operation, `tool_input` contains the task as TOON (or a TOON operation
row), and `tool_output` contains the resulting task, unblocking details, or
TOON-formatted error. Task tool calls independently continue through the
standard `PreToolUse` / `PostToolUse` dispatch and permission checks.

## OpenTelemetry

Backend calls, registry/config events, and the task tool emit tracing spans.
Backend operation spans carry:

- `task.backend`
- `task.operation`
- `task.id` when one task is addressed
- `task.status` when an operation returns a task
- `task.count`
- `task.duration_ms`
- `task.outcome` (`ok` or `error`)

Lifecycle notifications also create `task.hook.dispatch` spans with
`task.backend`, `task.operation` (the lifecycle event name), `task.id`,
`task.status`, `task.count`, `task.duration_ms`, and `task.outcome`. Hook
decisions and reasons are recorded as structured tracing fields. Failures are
returned to callers and recorded through tracing error events and the `Error`
hook; the backend does not replace failed writes with success-shaped results.
Beads backend spans additionally record `task.ready_count`; state changes,
dependency unblocks, and RON storage errors carry `task.backend = "beads_ron"`
and the operation outcome through the same traced backend and hook wrappers.
