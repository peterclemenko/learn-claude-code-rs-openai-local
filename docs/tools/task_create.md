# `task_create`

Create a durable task.

## Input

TOON:

```text
task_create[1]{id,subject,description,status,owner,blocked_by,priority,tags,metadata,text,limit}:
,Add API docs,Document cron tools,Pending,aoi,,2,"[""docs""]","{}",,
```

JSON:

```json
{
  "subject":"Add API docs",
  "description":"Document cron tools",
  "owner":"aoi",
  "blocked_by":[],
  "priority":2,
  "tags":["docs"],
  "metadata":{}
}
```

`subject` is required. Status, owner, dependencies, priority, tags, metadata, and ID are optional. The result is a `tasks[N]{...}` TOON table.
