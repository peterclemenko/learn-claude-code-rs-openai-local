# `shell_exec`

Execute a bounded, non-interactive shell command inside a validated `s18`
worktree lane using pure-Rust subprocess management (`bash`, `nu`, or `posh`
configured via `config/shell.ron`).

## Configuration (`config/shell.ron`)

- `enabled`: `bool` (default `true`)
- `kind`: `Bash` (`bash --noprofile --norc -c`), `Nu` (`nu --no-config-file -c`),
  or `Posh` (`pwsh -NoLogo -NoProfile -NonInteractive -Command`)
- `binary_path`: `Option<PathBuf>` (optional explicit executable path; rejects
  empty paths and `..` traversal)
- `default_timeout_secs`: `u64` (must be `> 0` and `<= max_timeout_secs`)
- `max_timeout_secs`: `u64` (must be `> 0`)
- `max_output_bytes`: `usize` (must be `> 0`)
- `args_prefix`: `Option<Vec<String>>` (inserts `-c` / `-Command` automatically
  before the command string if omitted)

## Input

TOON:

```text
shell_exec[1]{command,timeout_secs,worktree_lane}: "cargo test",30,"lane-1"
```

JSON:

```json
{"command":"cargo test","timeout_secs":30,"worktree_lane":"lane-1"}
```

- `command` (required): Shell command string.
- `timeout_secs` (optional): Per-call timeout in seconds, clamped to
  `max_timeout_secs`.
- `worktree_lane` (required): Target `s18` worktree lane name. Root-workspace
  fallback, `..` traversal, and symlink escapes are rejected.

## Output

```text
tool[1]{exit_code,timed_out,duration_ms,stdout,stderr,resource_meter}:
0,false,12,"test output","","1024/32768 (3.1%)"
```

## Permissions & Constraints

- Assigned `ToolRisk::High`; `PermissionManager` is re-checked on every
  invocation (never cached across `s17` `Idle` wakes).
- `strict` and `plan` permission modes always deny `shell_exec`.
- Child `stdout` and `stderr` are captured via separate pipes (never inheriting
  ACP `stdout`) and bounded to `max_output_bytes`.
- On timeout or future drop, the entire child process group is killed and
  reaped so no orphaned processes survive.
