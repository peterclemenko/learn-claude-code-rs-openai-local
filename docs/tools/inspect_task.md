# `inspect_task`

Inspect complete durable task details by ID.

## Input

TOON:

```text
inspect_task[1]{id}:
task-123
```

JSON:

```json
{"id":"task-123"}
```

The result includes status, priority, issue type, owner, tags, blockers, blocks, notes, comments, metadata, and timestamps.
