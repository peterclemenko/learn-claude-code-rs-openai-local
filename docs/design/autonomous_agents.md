# Autonomous Agents

## Lifecycle

Autonomous workers use three persistent states:

- `Working`: the worker has work or is performing an active work phase.
- `Idle`: the worker has no work and waits for inbox wakeups, task-ready signals, or the timeout.
- `Shutdown`: the cooperative loop has exited and runtime cleanup has completed.

The worker loop is event-driven in `Idle`: it selects across a cooperative stop signal, team inbox notifications, the task-ready fallback poll, and the idle timeout. It does not call the model while idle.

`idle` requests the `Working -> Idle` transition. `stop_worker` sets the stop signal and waits for graceful loop exit; cleanup runs only afterward.

## RON Configuration

`config/teams.ron` contains an `autonomous` section:

- `enabled`: enables worker spawning.
- `idle_poll_interval_ms`: bounded fallback task/inbox poll interval.
- `idle_timeout_secs`: transitions an idle worker to shutdown.
- `auto_claim_enabled`: allows role-matched task auto-claim.
- `max_workers`: maximum concurrent worker records.
- `shutdown_grace_secs`: maximum wait for cooperative loop exit.
- `min_wake_backoff_ms`: minimum delay between consecutive work phases.
- `task_lease_secs`: lease duration renewed during active turns.
- `max_task_attempts`: attempts before a task is quarantined.
- `max_wakes`: maximum consecutive wakeups before clean shutdown.
- `max_consecutive_errors`: consecutive wake or permission errors before circuit-breaker shutdown.

Invalid limits are rejected during RON loading.

## Claims

Task records include `owner`, `claimed_at`, `claim_source`, `claim_role`, and `required_role`.

A claim succeeds only when the task is `Pending`, has no owner, has no unresolved blockers, and `required_role` is unset or matches the worker role. The naive and Beads RON backends claim atomically under their task/store locks.

Claims use leases. A pending task is claimable when unowned, or when its
`lease_expires_at` has expired. Every claim/reclaim increments `attempt_count`.
Active work renews the lease. Reaching `max_attempts` transitions the task to
`Quarantined`; it is removed from the auto-claim path.

## TOON Context

Wake context is compact and preserves the normal OpenAI role alternation:

```text
worker_identity[1]{agent_id,role,team_id}:worker-a,builder,test-team
team_inbox[1]{id,kind,role,payload,trace_id,correlation_id}:...
tasks[1]{id,subject,description,status,owner,claimed_at,claim_source,claim_role,required_role,...}:...
```

Identity is re-injected in the system context. Inbox and claimed-task payloads are TOON rather than JSON.

The implementation keeps `worker_identity` in a system-message role header.
Inbox and task payloads are injected separately as bounded user blocks between
explicit `<<<UNTRUSTED...>>>` delimiters. Message `from` values matching the
worker agent ID are ignored as self-originated wakeups.

## Hooks

Worker lifecycle and errors dispatch through `HookDispatcher`:

- `WorkerStarted`
- `WorkerWorking`
- `WorkerIdle`
- `WorkerInboxWoken`
- `WorkerTaskClaimed`
- `WorkerIdleTimeout`
- `WorkerStopRequested`
- `WorkerShutdown`
- `WorkerCleanupCompleted`
- `WorkerError`
- `WorkerTaskReclaimed`
- `WorkerTaskQuarantined`
- `WorkerCircuitBreaker`

Task claims also use existing task lifecycle hooks.

## OpenTelemetry

Lifecycle spans use `worker.loop` and `worker.spawn` with:

- `worker.id`
- `worker.role`
- `worker.team_id`
- `worker.state`
- `worker.wake_reason`
- `task.id`
- `worker.idle_duration_ms`
- `worker.outcome`

Idle polling does not emit per-poll spans. Inbox wakeups and transitions emit lifecycle spans and hook payloads.
