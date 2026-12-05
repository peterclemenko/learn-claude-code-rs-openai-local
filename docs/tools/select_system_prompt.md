# `select_system_prompt`

List available RON system prompt templates or switch the active prompt.

## List prompts

TOON:

```text
select_system_prompt[1]{action,name}:
list,
```

JSON:

```json
{"action":"list"}
```

## Switch prompt

TOON:

```text
select_system_prompt[1]{action,name}:
switch,concise
```

JSON:

```json
{"action":"switch","name":"concise"}
```

Switching is subject to permission checks. Listing remains read-oriented.
