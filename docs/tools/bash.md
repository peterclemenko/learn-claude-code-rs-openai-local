# `bash`

Run a shell command through `bash -lc`.

## Input

TOON:

```text
bash[1]{command}: cargo test --workspace
```

JSON:

```json
{"command":"cargo test --workspace"}
```

## Output

```text
exec_result[1]{exit_code,stdout,stderr}:
0,"test output",""
```

The result includes the process exit code and captured standard streams. Permission and safety checks may deny a command.
