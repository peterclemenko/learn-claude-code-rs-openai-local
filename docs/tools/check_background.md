# `check_background`

Inspect one background job or list retained background jobs.

## Check one job

TOON:

```text
check_background[1]{id}: job-123
```

JSON:

```json
{"id":"job-123"}
```

## List jobs

TOON:

```text
check_background[1]{id}:,
```

JSON:

```json
{}
```

The result includes status, exit code, duration, timeout state, output truncation, stdout, and stderr.
