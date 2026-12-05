# `get_cron`

Get full runtime details for one scheduled job.

## Input

TOON:

```text
get_cron[1]{id}: daily-audit
```

JSON:

```json
{"id":"daily-audit"}
```

## Output

```text
cron_job[1]{id,name,schedule,enabled,last_run_status,next_run_at,run_count}:
daily-audit,Daily audit,interval:3600s,true,completed,2026-12-05T04:00:00Z,12
```

An unknown ID is reported as an error. This is read-only and permitted across inspection profiles.
