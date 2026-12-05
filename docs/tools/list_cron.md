# `list_cron`

List scheduled jobs in compact TOON form.

## Input

TOON:

```text
list_cron[1]{id}:,
```

JSON:

```json
{}
```

## Output

```text
cron_jobs[1]{id,name,schedule,enabled,last_run_status,next_run_at,run_count}:
daily-audit,Daily audit,interval:3600s,true,completed,2026-12-05T04:00:00Z,12
```

This is read-only and permitted across inspection profiles.
