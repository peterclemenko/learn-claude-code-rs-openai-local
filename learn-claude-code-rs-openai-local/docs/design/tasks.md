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
| `noop` | Isolated backend; lists and reads no tasks and does not persist writes |

Add a custom backend by implementing `TaskBackend`, then register it before
agent initialization with `register_task_backend` or
`register_task_backend_with_validator`. A validator can strictly check
backend-specific `backend_options`. The configuration selects only a registered
identifier, so switching implementations does not alter agent or tool code.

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
100 entries. `naive_task_system` accepts `backend_options.file_name`, which
must be a plain filename and defaults to `tasks.ron`; `noop` accepts no backend
options. Custom backends define their own accepted option keys in their
registry validator.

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
the existing tool registry; the checked-in task permission policies default to
asking before every operation.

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
