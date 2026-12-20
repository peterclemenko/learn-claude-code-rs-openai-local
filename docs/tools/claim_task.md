# claim_task

## Purpose

Manually claims a ready task for a worker, or the first ready role-matched task when `task_id` is omitted.

## Input

TOON:

```text
claim_task[1]{agent_id,task_id}:worker-a,task-123
```

JSON:

```json
{"agent_id":"worker-a","task_id":"task-123"}
```

## Result

TOON:

```text
task_claim[1]{id,owner,role,claimed_at,claim_source,required_role}:task-123,worker-a,builder,2026-01-01T00:00:00Z,manual,builder
```

## Permission

Mutating task state; blocked in `plan` and subject to the configured `claim_task` permission rule.
