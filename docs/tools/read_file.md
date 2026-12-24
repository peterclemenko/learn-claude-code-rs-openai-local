# `read_file`

Read a UTF-8 text file. The encoded TOON result is capped at 64 KiB and ends
with a truncation marker when the content does not fit. During an ACP session,
absolute and relative paths must resolve inside that session's workspace;
canonical path checks reject parent traversal and symlink escapes.

## Input

TOON:

```text
read_file[1]{path}: README.md
```

JSON:

```json
{"path":"README.md"}
```

## Output

```text
read_result[1]{path,content}:
"README.md","# Project"
```

The tool is read-only and can be used in inspection and plan profiles.
