# ACP stdio adapter

The optional `--acp` mode exposes the shared `Agent::run_prompt` harness through
ACP v1 without changing REPL or one-shot prompt dispatch. ACP framing owns
stdout; tracing output is enabled on stderr only in this mode.

## Runtime layout

- `learn-claude-code-rs-openai-local/src/acp.rs` implements stdio setup, ACP
  request handlers, per-session FIFO workers, cancellation, trace context
  helpers, and coordinator-facing `SwarmDispatch`/`EdgeArtifact` types.
- `agent.rs` injects the current turn's W3C headers into the local
  OpenAI-compatible chat-completion request.
- `tools/bash.rs` runs ACP shell commands from the session cwd and kills a
  child process if its turn future is cancelled.
- `tools/file.rs` resolves relative paths against the session cwd and rejects
  canonical paths outside that workspace.

Each session has a bounded four-item pending FIFO in addition to its active
turn. A full lane returns a busy JSON-RPC error and emits a dropped status.
`session/cancel` cancels only the active turn by default; setting
`_meta.cancel_all` to `true` cancels active and queued turns. Queued work
receives a stable turn ID and cancellation token. `session/update` carries
queued, started, cancelled, and dropped status text, plus completed assistant
output.

Prompt `_meta.traceparent` and `_meta.tracestate` are extracted with the W3C
`TraceContextPropagator`. A `swarm.node.turn` span is created under that remote
parent, and its context is injected into OpenAI HTTP headers and update
`_meta`. Errors produce `swarm.node.edge_error` spans, an error event, error
status, and an error counter. `EdgeArtifact` and `edge_is_unlocked` are the
outer coordinator contract: success edges unlock only for `Ok`, error edges
unlock only for `Error`, and unguarded edges remain coordinator policy.

## Current boundaries

The ACP lane deliberately does not implement a DAG scheduler; a swarm
coordinator should dispatch independent branches into independent sessions and
use `epoch` to reject stale completions. The existing harness has no MCP client
or baseline MCP definitions, so client-provided `session/new.mcpServers` are
not started or merged. The local chat client currently uses the existing
non-streaming completion path; separate connect and SSE idle timeouts therefore
remain a responsibility of a future streaming client implementation. The
15-second worker heartbeat is cancellation-aware.
