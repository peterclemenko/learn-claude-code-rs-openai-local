# `write_file`

Atomically create or replace a UTF-8 text file using a temporary file in the
destination directory followed by rename. A failed write/rename leaves the
existing destination untouched and removes the temporary file when possible.
During an ACP session, the target must resolve inside the session workspace;
parent traversal and symlink escapes are rejected.

## Input

TOON:

```text
write_file[1]{path,content}: "notes.txt","first line\nsecond line"
```

JSON:

```json
{"path":"notes.txt","content":"first line\nsecond line"}
```

Both fields are required strings. Parent directories must already exist.

## Output

```text
write_result[1]{path,status}:
"/workspace/notes.txt","written"
```

The tool changes files and is subject to permission checks. Plan and strict
profiles may deny it.
