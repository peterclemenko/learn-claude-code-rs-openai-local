# `edit_file`

Atomically replace exactly one occurrence of a text fragment in a UTF-8 file.
The tool rejects an empty or non-unique `old_string` without modifying the
file. During an ACP session, the target must resolve inside the session
workspace; parent traversal and symlink escapes are rejected.

## Input

TOON:

```text
edit_file[1]{path,old_string,new_string}: "notes.txt","old value","new value"
```

JSON:

```json
{"path":"notes.txt","old_string":"old value","new_string":"new value"}
```

All fields are required strings.

## Output

```text
edit_result[1]{path,status}:
"/workspace/notes.txt","edited"
```

The tool changes files and is subject to permission checks. Plan and strict
profiles may deny it.
