# `manage_cron`

Update, pause, resume, or manually trigger a scheduled job.

## Pause or resume

```json
{"action":"pause","id":"daily-audit"}
```

```json
{"action":"resume","id":"daily-audit"}
```

TOON:

```text
manage_cron[1]{action,id}: pause,daily-audit
```

## Trigger now

```json
{"action":"trigger","id":"daily-audit"}
```

Triggering returns `cron_run[1]{job_id,status,message,duration_ms}:`.

## Update

```json
{
  "action":"update",
  "id":"daily-audit",
  "name":"Audit workspace",
  "enabled":true,
  "timeout_secs":60
}
```

Updating also accepts schedule and action fields. These operations require mutating schedule permission.
