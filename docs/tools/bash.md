# `bash`

Run a shell command through `bash -lc`. Standard output and error are drained
asynchronously while retaining only bounded data, so large streams cannot
unboundedly grow agent context. The combined encoded result is capped at 64
KiB; truncated streams include a marker. Child output is captured and is never
written directly to ACP stdout.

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

The result includes the process exit code and bounded standard streams.
Permission and safety checks may deny a command.
