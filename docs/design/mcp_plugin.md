# MCP plugin integration

MCP servers are configured in `config/mcp.ron` and communicate over child-process
stdio. RMCP owns the child stdout pipe and uses it exclusively for JSON-RPC; the
child stderr pipe is drained into structured tracing events. The transport uses
process-tree cleanup and kills the child if connection setup is cancelled or the
client is dropped.

## Manifest

The manifest is strict RON (`deny_unknown_fields`) and is validated before any
server is spawned:

```ron
(
    plugin: "local",
    allow_unpinned_runners: false,
    approved_servers: ["files"],
    allowed_http_hosts: [],
    servers: [
        (
            name: "files",
            enabled: true,
            command: "/nix/store/.../bin/files-mcp",
            args: ["--stdio"],
            env: [],
            connect_timeout_secs: 10,
            call_timeout_secs: 30,
            max_concurrency: 4,
            max_failures: 3,
            quarantine_backoff_secs: 5,
            risk_default: Read,
        ),
    ],
)
```

`plugin` and server/tool names form the exposed name
`mcp__{plugin}__{server}__{tool}`. Each component is restricted to ASCII
letters, digits, `_`, and `-`; `__` is reserved as the delimiter. The
`approved_servers` list is an explicit permission allowlist. An empty list
therefore exposes tools for discovery but prevents their execution.

Commands must be non-empty and must not contain a `..` component. Relative
command paths that exist are canonicalized and may not escape the manifest
directory through a symlink. Environment overrides for PATH, dynamic-loader
injection, or names suggesting secrets/tokens/keys are rejected. Package
runners such as `npx` are rejected unless `allow_unpinned_runners` is explicitly
enabled. The `.claude-plugin/plugin.json` importer is not enabled by default.

The optional `mcp-streamable-http` Cargo feature enables RMCP's reqwest/rustls
transport dependencies; the default build only supports stdio. HTTP hostnames
are represented by `allowed_http_hosts`, and any future HTTP endpoint must be
matched against this allowlist before connection.

## Discovery and authoritative routing

`McpToolRouter` connects enabled servers with bounded initialization, calls
`tools/list`, and caches the returned definitions. It maintains a
`HashMap<String, RegisteredMcpTool>` keyed by the exposed name. The value stores
the canonical plugin, server, tool, risk, transport, and TOON signature; call
routing uses that record rather than splitting an untrusted model-provided
name. Duplicate exposed names fail refresh deterministically.

MCP tools are advertised beside native tools in the OpenAI tool list. Their
description includes the TOON input/output signatures and bounded, explicitly
untrusted description/schema data; JSON Schema is not advertised as a model
parameter schema. `/mcp` and `/tools` render TOON status/tool summaries.

## Permission and trust boundary

Every invocation passes through the same `ToolRegistry` dispatch lifecycle as
native tools: PreToolUse hooks, a fresh `PermissionManager` check, execution,
error recovery, and PostToolUse hooks. Approval is not cached across calls or
worker wakes. Unapproved servers are denied. `Read`, `Write`, and `High` risk
are set by the manifest; untrusted MCP annotations can only increase risk.
Strict and plan modes reject Write and High risk calls.

Tool definitions, schemas, arguments, and results originate outside the agent
and are untrusted data. They are bounded and encoded in delimited TOON records;
they are never added to the immutable system identity. MCP arguments are
normalized to include the source, plugin, server, tool, risk, and any known
worktree lane before permission checks. Results are returned in the normal
OpenAI `tool` message, preserving system/user/assistant/tool role alternation.

## Backpressure and quarantine

Each server has a semaphore sized by `max_concurrency`. Connection setup and
calls have independent timeouts. Consecutive call failures are counted; at
`max_failures`, the server is quarantined for
`quarantine_backoff_secs * 2^(round - 1)`. A successful call clears the
consecutive failure count. Calls during quarantine fail promptly rather than
blocking workers. After the backoff, a later call may retry the server.

Health and routing locks are released before callbacks and network operations.
Hooks can safely inspect the tool router while MCP lifecycle callbacks run.
Lifecycle hook event names are `McpServerConnected`, `McpServerDisconnected`,
and `McpServerQuarantined`; ordinary call start/finish/error behavior uses the
existing PreToolUse, PostToolUse, Error, and Recovery lifecycle.

## Tracing

MCP spans use structured tracing attributes intended for the OpenTelemetry
layer:

| Attribute | Meaning |
| --- | --- |
| `mcp.plugin` | Plugin identifier |
| `mcp.server` | Configured server name |
| `mcp.tool` | Canonical remote tool name |
| `mcp.risk` | Effective capability risk |
| `mcp.transport` | Transport kind |
| `mcp.outcome` | `ok` or `error` |
| `mcp.duration_ms` | Bounded call duration |
| `mcp.quarantined` | Whether the server is quarantined |

The MCP module does not write protocol data or diagnostics to parent stdout.
The stdio child stdout is reserved for JSON-RPC framing, including when ACP is
serving its own stdio JSON-RPC connection.
