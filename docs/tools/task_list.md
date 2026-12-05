# `task_list`

List durable tasks with optional filters.

## Input

TOON:

```text
task_list[1]{id,subject,description,status,owner,blocked_by,priority,tags,metadata,text,limit}:
,,,"Pending",aoi,,,,"{}",,50
```

JSON:

```json
{"status":"Pending","owner":"aoi","text":"docs","tags":["docs"],"limit":50}
```

Supported filters include `status`, `owner`, `text`, `tags`, and `limit`. The result is a `tasks[N]{...}` TOON table.
