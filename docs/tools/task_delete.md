# `task_delete`

Delete a durable task and remove references to it from dependencies.

## Input

TOON:

```text
task_delete[1]{id,subject,description,status,owner,blocked_by,priority,tags,metadata,text,limit}:
task-123,,,,,,,,,,
```

JSON:

```json
{"id":"task-123"}
```

## Output

```text
task_deleted[1]{id,deleted}:
task-123,true
```
