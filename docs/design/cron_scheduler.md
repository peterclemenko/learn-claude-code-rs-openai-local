# Cron Scheduler

The cron scheduler provides thread-safe, recurring and one-shot work for the local Rust agent. It is implemented under `src/cron/`, uses only pure-Rust `chrono` and `cron` parsing, and is configured through RON.

## RON configuration

`config/cron.ron` contains:

```ron
(
    enabled: true,
    tick_interval_ms: 1000,
    max_concurrent_jobs: 4,
    max_jobs: 100,
    misfire_policy: Skip,
    default_timeout_secs: 300,
    persist_state_path: "config/cron.state.ron",
    jobs: [],
)
```

- `enabled` disables the scheduler without removing persisted definitions.
- `tick_interval_ms` controls schedule evaluation.
- `max_concurrent_jobs` and `max_jobs` bound concurrency and retained definitions.
- `misfire_policy` is `Skip`, `RunOnce`, or `CatchUpBounded`.
- `default_timeout_secs` is the fallback action timeout.
- `persist_state_path` stores runtime state as RON.
- `jobs` contains optional predefined jobs.

The absent-config path is a safe default with scheduling enabled, one-second ticks, four concurrent jobs, and 100 retained jobs.

## Schedule forms

Schedules use:

- `ScheduleSpec::Cron("0 0 * * * * *")`
- `ScheduleSpec::Interval { seconds: 60 }`
- `ScheduleSpec::OneShot { at: "2026-12-05T03:00:00Z" }`

Cron expressions follow the existing pure-Rust `cron` crate grammar. Invalid expressions are rejected before a job is registered.

## Actions

Jobs use `CronAction`:

- `Prompt(String)` captures a bounded prompt notification for agent-context integration.
- `Tool { name, payload }` is designed to dispatch through `ToolRegistry` and therefore inherits tool permissions and hooks.
- `BackgroundShell(String)` is designed to hand off through `BackgroundManager`.
- `Noop` records schedule execution for deterministic use and testing.

Runtime notifications are drained once at agent turn boundaries and appended to the active system context as TOON. This is a system-context update, not an extra user/assistant/tool message, so OpenAI-compatible role alternation remains unchanged.

## Agent tools

| Tool | Access |
|---|---|
| `schedule_cron` | Mutating create/delete |
| `manage_cron` | Mutating update/pause/resume/trigger |
| `list_cron` | Read-only |
| `get_cron` | Read-only |

Tool signatures and results are advertised in the OpenAI function description with TOON signatures and `parameters: None`.

Example TOON schedule table:

```text
cron_jobs[1]{id,name,schedule,enabled,last_run_status,next_run_at,run_count}:
audit,Daily audit,interval:60s,true,completed,2026-12-05T03:00:00Z,12
```

## Permissions

`strict` and `plan` profiles deny `schedule_cron` and `manage_cron`. `list_cron` and `get_cron` remain read-only and allowed. `default` asks for mutating approval; `auto` follows tool rules and normally asks for unconfigured writes. Programmatic Rust API calls are trusted and bypass prompt-tool permission checks when a GUI/API caller invokes `CronScheduler` directly.

## Hooks

Lifecycle events dispatched through `HookDispatcher`:

- `CronRegistered`
- `CronUpdated`
- `CronDeleted`
- `CronPaused`
- `CronResumed`
- `CronTriggered`
- `CronCompleted`
- `CronSkipped`
- `CronFailed`

Hook contexts include the cron job ID through `tool_name = "cron:<id>"`, the schedule in `tool_input`, and the latest status in `tool_output`.

## OpenTelemetry

The scheduler emits tracing spans and events for schedule evaluation, registration, updates, triggers, misfires, overlap skips, completion, failure, and state changes. Key span fields are:

- `cron.job.id`
- `cron.job.name`
- `cron.schedule`
- `cron.run.status`
- `cron.run.duration_ms`
- `cron.misfire_count`

No cron module, tool, or test uses stdout/stderr printing or subscriber formatting. Tests use tracing and `InMemorySpanExporter` through the repository test telemetry harness.
