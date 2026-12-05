# `read_file`

Read a UTF-8 text file.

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
