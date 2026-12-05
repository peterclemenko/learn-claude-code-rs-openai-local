# `check_tasks`

Check and filter tasks with a bounded inspection query.

## Input

TOON:

```text
check_tasks[1]{status,ready_only,owner,tag,label,query,limit}:
Pending,true,aoi,docs,,documentation,25
```

JSON:

```json
{"status":"Pending","ready_only":true,"owner":"aoi","tag":"docs","query":"documentation","limit":25}
```

`ready_only` and `limit` are supported. `tag` and `label` are both converted to task tag filters.

## Output

The output contains `task_query[1]{...}` followed by `tasks[N]{...}`. The configured backend limit may cap a larger requested limit.
