# `memory`

Recall, remember, list, forget, or health-check durable memories.

## Input

TOON signature:

```text
memory[1]{action,category,content,tags,scope,metadata,query,id,limit}:
```

Examples:

```text
memory[1]{action,category,content,tags,scope,metadata,query,id,limit}:
remember,Fact,Cargo tests pass,,,{},,,
```

```json
{"action":"recall","query":"cargo tests","limit":10}
```

Actions are `recall`, `remember`, `forget`, `list`, and `health_check`.

## Outputs

Remember:

```text
memory_saved[1]{id}:
memory-id
```

Forget:

```text
memory_forgotten[1]{id,forgotten}:
memory-id,true
```

Health:

```text
memory_health[1]{backend,status}:
naive,healthy
```

Memory mutations normally require permission approval.
