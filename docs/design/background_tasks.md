# Background task system

The background subsystem runs bounded shell jobs without blocking the agent's
tool loop. It is an in-process Rust manager over Tokio processes; it does not
persist job records or invoke an external task-management CLI. Job IDs and
terminal records remain available for the lifetime of the shared manager.

## Configuration and bounds

`config/background.ron` configures process limits:

```ron
(
    max_concurrent_jobs: 4,
    default_timeout_secs: 300,
    max_output_bytes: 65536,
)
```

The config is strict RON. Missing files use these validated defaults; malformed
RON or values outside the supported ranges fail manager initialization.
`max_concurrent_jobs` counts reservations as well as running processes.
`default_timeout_secs` is a per-job wall-clock limit. `max_output_bytes` is an
aggregate stdout/stderr retention limit per job; both pipes continue draining
after the cap so a noisy child cannot deadlock. Jobs report `output_truncated`
when bytes were discarded.

On Unix, each job starts in a separate process group. Timeout, explicit
cancellation, and manager drop signal that group and await the direct child so
descendants are not left running. `kill_on_drop` is a fallback. The manager
does not pass interactive stdin to child commands.

## Runtime and tools

`AgentRuntime` owns one shared `Arc<BackgroundManager>`. Parent agents and
delegated agents share it. `background_run` starts a command and returns its
job ID; `check_background` accepts an optional ID and returns either one job's
details or the retained job list. Both tools accept TOON signatures and JSON
objects. Job output and list results use TOON tables. A missing ID is reported
as a tool error rather than an empty success.

All tools use the normal `ToolRegistry` pipeline: `PreToolUse`, permission
evaluation, execution, and `PostToolUse`. `background_run` defaults to Ask and
is blocked by plan mode and the strict profile. `check_background` is
read-only and allowed in default, auto, plan, and strict modes unless a
permission rule overrides it. Cancellation is exposed to Rust callers through
`BackgroundManager::cancel_background`; there is no cancellation tool.

At each agent turn boundary, terminal-job notifications are drained once and
inserted into the system context as a `background_notifications` TOON table.
This changes only system-message content; it does not alter OpenAI message-role
ordering.

## Lifecycle hooks

The shared `HookDispatcher` receives these lifecycle events:

- `BackgroundSpawned`
- `BackgroundCompleted`
- `BackgroundTimedOut`
- `BackgroundFailed`
- `BackgroundCancelled`

Spawn, execution, and process errors also dispatch `Error`. Event details are
carried as a TOON `background_event` or `background_error` payload in the hook
context. Add matching rules to `config/hooks.ron` to run a configured native or
external hook.

## OpenTelemetry

Manager, tool, and worker spans are parent-linked. The spawned worker captures
the current tracing subscriber before crossing the Tokio task boundary. Spans
record `bg.backend`, `bg.operation`, `bg.id`, `bg.command`, `bg.status`,
`bg.count`, `bg.exit_code`, `bg.duration_ms`, `bg.timed_out`, and `bg.outcome`
where applicable. Lifecycle dispatches and failures are recorded with
`tracing`; the subsystem and its tests do not write to stdout or stderr.

## Verification

The focused tests cover configuration validation, output truncation, timeout,
concurrency caps, cancellation and manager-drop cleanup, lifecycle hooks,
OpenTelemetry parentage/attributes, TOON and JSON tool inputs, permission
profiles, compatibility with existing synchronous tools and task backends,
and notification injection without message-role drift. Run `just test-all` and
`just test-otel` for the workspace suites.
