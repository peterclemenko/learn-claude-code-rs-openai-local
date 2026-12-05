# `task_get`

Get one durable task by ID.

## Input

TOON:

```text
task_get[1]{id,subject,description,status,owner,blocked_by,priority,tags,metadata,text,limit}:
task-123,,,,,,,,,,
```

JSON:

```json
{"id":"task-123"}
```

The `id` field is required. The result contains the task in a `tasks[N]{...}` TOON table.
