# idle

## Purpose

Transitions an autonomous worker from `Working` to `Idle` without calling the model.

## Input

TOON:

```text
idle[1]{agent_id}:worker-a
```

JSON:

```json
{"agent_id":"worker-a"}
```

## Result

TOON:

```text
worker_status[1]{agent_id,role,team_id,state}:worker-a,builder,test-team,Idle
```

## Permission

Mutating worker state; blocked in `plan` and subject to the configured `idle` permission rule.
