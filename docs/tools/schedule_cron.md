# `schedule_cron`

Create or delete a cron, interval, or one-shot scheduled job.

## Create

TOON:

```text
schedule_cron[1]{action,id,name,schedule}: create,daily-audit,Daily audit,0 0 0 * * * *
```

JSON:

```json
{
  "action":"create",
  "id":"daily-audit",
  "name":"Daily audit",
  "schedule_kind":"cron",
  "schedule":"0 0 0 * * * *",
  "timezone":"UTC",
  "enabled":true,
  "timeout_secs":300,
  "action_type":"noop"
}
```

For interval schedules use `schedule_kind:"interval"` and a numeric seconds string. For one-shot schedules use `schedule_kind:"once"` and an RFC3339 time.

Supported action types are `noop`, `prompt`, `tool`, and `background_shell`. Tool actions use `tool_name` and `tool_payload`.

## Delete

```json
{"action":"delete","id":"daily-audit"}
```

Creation and deletion require mutating schedule permission.
