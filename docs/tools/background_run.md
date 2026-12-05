# `background_run`

Start a bounded asynchronous shell job.

## Input

TOON:

```text
background_run[1]{command}: cargo test --workspace
```

JSON:

```json
{"command":"cargo test --workspace"}
```

## Output

```text
background_job[1]{id,status}:
job-123,Running
```

Use the returned ID with `check_background`. The command is subject to normal permission and safety checks.
