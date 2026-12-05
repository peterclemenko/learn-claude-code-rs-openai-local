# `task_update`

Update an existing durable task.

## Input

TOON:

```text
task_update[1]{id,subject,description,status,owner,blocked_by,priority,tags,metadata,text,limit}:
task-123,Updated title,,Completed,-,,~,,{},,
```

JSON:

```json
{"id":"task-123","status":"Completed","owner":null,"priority":null}
```

`id` is required. In JSON, use `null` to clear owner or priority. In TOON, `~` clears a value and `-` leaves an owner value unchanged.
