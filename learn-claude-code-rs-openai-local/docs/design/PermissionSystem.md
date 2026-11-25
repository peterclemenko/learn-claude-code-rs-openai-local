# Permission System

The permission manager loads RON configuration from `config/permissions/`,
evaluates each tool call synchronously, and returns `Allow`, `Deny`, or `Ask`.
Tool dispatch applies the result before executing a tool.

## Configuration layout

```text
config/permissions/
├── default.ron
├── <tool_name>.ron
└── profiles/
    └── <profile_name>/
        ├── profile.ron
        └── permissions/
            └── <tool_name>.ron
```

`default.ron` selects the fallback mode, optional startup profile, and whether
an "Always allow" choice is persisted:

```ron
(
    fallback_mode: Default,
    active_profile: None,
    persist_always_allow: true,
)
```

Each tool file uses `ToolPermissionConfig`. Rules are evaluated against a
tool-specific permission value and use `WildMatch` wildcard patterns, not
regular expressions:

```ron
ToolPermissionConfig(
    tool_name: "check_tasks",
    default_behavior: Allow,
    safety_checks_enabled: false,
    rules: [
        PermissionRule(
            action: Deny,
            pattern: "*sensitive*",
            reason: "This request is not permitted.",
        ),
    ],
)
```

Valid rule actions and default behaviors are `Allow`, `Deny`, and `Ask`.
`PermissionRule` requires `action`, `pattern`, and `reason`; unknown fields are
rejected. The tool configuration filename must match its `tool_name`.

Profile metadata uses `ProfileConfig`:

```ron
ProfileConfig(
    name: "strict",
    description: "Read-only planning profile",
    fallback_mode: Plan,
    enforce_strict_bash_checks: true,
)
```

The checked-in `strict` profile is named `"strict"` but is not a separate
permission mode; its `fallback_mode: Plan` supplies its behavior. Activating a
profile reloads the base tool configurations, then replaces each tool
configuration for which the profile has an override. It does not merge rule
lists.

## Permission evaluation

For `bash`, the value matched by rules is the parsed `command`; for
`read_file`, `write_file`, and `edit_file`, it is the parsed `path`. Other tools
are matched against their full input payload. Inputs may use the supported
JSON or TOON field parsing.

Evaluation order is:

1. The first matching `Deny` rule denies the call in every mode.
2. In `Plan` mode, non-read-only tools are denied and read-only tools are
   allowed. The read-only set is `read_file`, `task_get`, `task_list`,
   `check_tasks`, and `inspect_task`.
3. If applicable, bash safety checks run. A flagged dangerous command is
   denied; other flagged commands require approval.
4. A matching `Ask` rule requires approval; otherwise a matching `Allow` rule
   allows the call.
5. In `Auto` mode, read-only tools are allowed and other tools require
   approval.
6. In `Default` mode, the tool's `default_behavior` applies. Tools without a
   configuration default to `Ask`.

Within each action, the first matching rule in the configured list is used.
Bash safety checks are separate from permission rules and are applied when the
tool configuration enables them or the active profile sets
`enforce_strict_bash_checks`.

## Modes, profiles, and approval

`/mode default`, `/mode plan`, and `/mode auto` set an in-memory mode override.
`/profile <name>` loads a profile and clears that override. Profile names may
contain ASCII letters, digits, hyphens, and underscores.

When a call requires approval, the user can allow it once, deny it, or always
allow that tool. "Always allow" adds an `Allow` rule with pattern `"*"`. When
`persist_always_allow` is true and a profile is active, the updated
configuration is written to that profile's tool file; otherwise the rule is
only held in memory.

## Observability

`PermissionManager::check` is synchronous and does not create its own
OpenTelemetry span. Tool dispatch and task operations provide their own
instrumentation. Repeated user denials emit a `tracing::warn!` event after
three consecutive denials.
