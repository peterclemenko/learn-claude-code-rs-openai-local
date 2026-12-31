# `s20_tool_refactor`: Unified Typed Tool Router & Proc-Macro Descriptors

## Overview

`s20_tool_refactor` and `s20_tool_refactor_macros` unify native Rust tools (`bash`, `shell_exec`, `read_file`, `write_file`, `edit_file`), `s19` MCP tools (`RegisteredMcpTool`), `s17` leased workers, `s18` worktree lanes, `config/inference.ron` profiles, and ACP `stdio` control behind:

- One typed descriptor macro: `#[derive(ToonToolInput)]`
- One execution context: `s20_tool_refactor::ToolContext`
- One unified router: `tools::ToolRouter` (`tools::ToolRegistry`)
- One permission gate: `permission::PermissionManager`

## Architecture

### 1. Compile-Time Descriptors (`s20_tool_refactor_macros`)

`#[derive(ToonToolInput)]` with `#[tool_input(name = "...", risk = "Read|Write|High")]` generates:

- `tool_name() -> &'static str`
- `parameters_signature() / toon_signature() -> &'static str`
- `risk() -> ToolRisk`
- `field_names() -> &'static [&'static str]`
- `schema_fields() -> &'static [ToolSchemaField]` (preserving `required` vs `Option<T>` metadata without global mutable state or permission bypasses)

### 2. Unified `ToolContext` (`s20_tool_refactor`)

`ToolContext` carries `team_id`, `worker_id`, `task_id`, `attempt`, `epoch`, `worktree_lane`, `worktree_lane_root`, `inference_profile`, `trace_id`, and `resource_meter`.

### 3. Unified `ToolRouter` (`src/tools/mod.rs`)

`ToolRouter::dispatch_with_context` routes both `ToolSource::Native` and `ToolSource::Mcp` calls through a single pipeline:

1. **Input & Containment Validation**: Deserializes typed inputs and enforces `s18` `resolve_contained_lane_path` / symlink containment for `shell_exec` and file tools.
2. **Per-Call Permission Gate**: Locks `PermissionManager`, calls `check_with_risk` / `check_mcp`, and **immediately drops the lock** before hooks or I/O. No permission decisions are cached across `s17` `Idle` wakes; `strict` and `plan` modes deny `Write`/`High` tools and unapproved external MCP servers.
3. **Lock-Free Hooks**: Invokes `HookDispatcher` (`PreToolUse` / `PostToolUse`) with zero router, `PermissionManager`, `TaskBackend`, or worktree-index locks held.
4. **Inference Profile Compatibility**: `openai_tools_for_profile(supports_tools)` emits OpenAI tool definitions when `supports_tools: true` and returns `None` when `supports_tools: false` (phone profiles), allowing TOON-delimited text loops (`summary_toon()`) without mutating stored `system` identity or polluting ACP `stdout`.
5. **OpenTelemetry Spans**: Every `tool.execution` span records `tool.name`, `tool.source`, `tool.risk`, `tool.outcome`, `tool.duration_ms`, `worktree.lane`, and `inference.profile`.
