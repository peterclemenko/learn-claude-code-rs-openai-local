# `todo_write`

Replace the active in-memory todo list. Duplicate IDs and empty descriptions are rejected.

## Input

TOON:

```text
todo_write[2]{id,description,status}:
1,Add documentation,InProgress
2,Run tests,Pending
```

JSON:

```json
{"tasks":[
  {"id":1,"description":"Add documentation","status":"InProgress"},
  {"id":2,"description":"Run tests","status":"Pending"}
]}
```

Valid statuses are `Pending`, `InProgress`, `Completed`, and `Failed`.

## Output

```text
tasks[2]{id,description,status}:
1,Add documentation,InProgress
2,Run tests,Pending
```
