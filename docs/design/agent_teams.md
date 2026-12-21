# Agent teams

`TeamMessageSystem` is the shared in-process and external transport bus for
agent teams. Every agent runtime owns one shared `Arc<TeamMessageSystem>` and
parent/delegated agents use the same team inbox and transport configuration.
The default transport is `naive`: it queues bounded messages in Rust memory,
makes no broker connection, and works for local/iOS companion and TTRPG flows.

## RON configuration

`config/teams.ron` is strict RON and is loaded with validated defaults when the
file is absent:

```ron
(
    backend: "naive",
    team_id: "default-team",
    role: "leader",
    max_queue_depth: 128,
    turn_inbox_limit: 16,
    mqtt: (
        broker_url: "mqtt://127.0.0.1:1883",
        topics: (
            publish: "teams/events",
            subscribe: "teams/#",
        ),
        qos: 0,
        tls: (
            enabled: false,
            ca_cert: None,
            client_cert: None,
            client_key: None,
        ),
    ),
    nats: (
        servers: ["nats://127.0.0.1:4222"],
        subject_prefix: "teams",
        headers: {},
        jetstream: (
            enabled: false,
            stream: "teams",
            consumer: "agents",
        ),
    ),
    a2a: (
        peers: [],
        discovery: true,
        timeout_ms: 5000,
        role_mappings: {},
    ),
)
```

Unknown RON fields and invalid endpoints are rejected. MQTT QoS is 0-2. MQTT
broker URLs must use `mqtt:` or `mqtts:`. NATS servers must use `nats:` or
`tls:`. A2A peer/discovery URLs must use `http:` or `https:`. Queue and timeout
bounds are enforced at load and patch time.

## Runtime Rust functions

Code hooks and Rust callers can use typed functions on `TeamMessageSystem`:

- `set_transport_backend(backend, source)` switches between `"naive"`,
  `"mqtt"`, `"nats"`, and `"a2a"` and returns the previous/current result.
- `update_transport_config(patch, source)` validates and applies a
  `TransportConfigPatch` atomically.
- `register_a2a_peer(peer, source)` validates and registers an `A2aPeer`.
- `transport_status()` returns the backend, team identity, role, queue depth,
  peer count, and last switch source.
- `publish(...)` queues a TOON payload with trace/correlation IDs;
  `publish_async(...)` also sends it through the selected external transport.
- `drain_for_turn(limit)` removes at most the configured bounded turn amount.
- `render_drain_toon(...)` emits a bounded TOON table for system context.

These functions are permission-aware. They check
`team_transport_switch`, `team_transport_update`, and
`team_a2a_register` through `PermissionManager`.

## Testing

`just test-teams` exercises the in-memory `naive` path, RON validation, hooks,
permissions, bounded TOON injection, and A2A using an in-process mock peer and
Agent Card server. `just test-teams-brokers` starts temporary local
`mosquitto` and `nats-server` instances for MQTT and NATS integration tests;
processes and temporary state are cleaned up even on failure.
Use `just test-teams-brokers-verbose` to also start CLI subscribers for
`s15/#` and `s15.>`; their output shows the received topic/subject and message
payload alongside the Rust publish-test results.
`just test-teams-otel` runs team, hook, and permission span/trace-propagation
tests.

## Transport behavior

`naive` is local, brokerless, and uses a bounded in-memory inbox. `mqtt`
publishes JSON team messages using the configured broker, topic, and QoS;
`mqtts:` URLs or `tls.enabled` use rustls system roots. Custom MQTT certificate
file paths currently fail explicitly. `nats` publishes to
`{subject_prefix}.messages` with configured headers; optional JetStream creates
or opens the configured stream and waits for its acknowledgement. `a2a` uses
peer URLs and, when enabled, resolves the task endpoint from the Agent Card's
`url` field. External messages retain team message trace IDs and correlation
IDs.

Before every non-naive switch, the complete candidate config is validated.
Switch failures keep the system usable and fall back to `naive`. Invalid
targets and invalid patched endpoints do not replace the current valid config
except as an explicit clean fallback to the local transport.

## Hook and re-entry safety

Lifecycle and transport events are dispatched through the shared
`HookDispatcher`:

- `TeamTransportSwitched`
- `TeamTransportSwitchFailed`
- `TeamConfigUpdated`
- `TeamPeerRegistered`
- `TeamMessagePublished`
- `TeamInboxDrained`
- `TeamInboxError`

Hook sources must be non-empty and are recorded in `TransportStatus` and
telemetry. A switch guard blocks re-entry while a Rust function is performing
the swap. Dispatch is source-linked and hook-triggered code changes are not
allowed to recursively re-enter another transport operation. Hook failures
dispatch `TeamInboxError`/`TeamTransportSwitchFailed` as applicable and never
silently report success.

## Turn context and role ordering

`drain_for_turn` is bounded by both the turn limit and `max_queue_depth`.
It produces an agent-team TOON table inside the existing system message.
No team/user/assistant role is inserted after the active turn, so OpenAI
role alternation is preserved.

## OpenTelemetry

Team spans record:

- `team.id`
- `team.transport`
- `team.role`
- `team.switch_source`
- `msg.id`
- `msg.kind`
- `msg.queue_depth`
- `msg.duration_ms`
- `msg.outcome`

Published, drained, switched, and A2A task payloads carry `trace_id`,
`span_id`, and `correlation_id`. The implementation uses `tracing` +
OpenTelemetry and no stdout/stderr logging.
