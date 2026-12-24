use std::{
    fs, io,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    process::{Child, ChildStdout, Command},
};
use walkdir::WalkDir;

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_path_buf()
}

fn copy_directory(source: &Path, destination: &Path) -> io::Result<()> {
    for entry in WalkDir::new(source) {
        let entry = entry.map_err(io::Error::other)?;
        let relative = entry
            .path()
            .strip_prefix(source)
            .map_err(io::Error::other)?;
        let target = destination.join(relative);
        if entry.file_type().is_dir() {
            fs::create_dir_all(target)?;
        } else if entry.file_type().is_file() {
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

fn acp_test_root() -> Result<TempDir> {
    let root = tempfile::tempdir()?;
    let config_dir = root.path().join("config");
    fs::create_dir_all(&config_dir)?;

    let repo_config = repository_root().join("config");
    for file in ["agent.ron", "prompts.ron", "compaction.ron"] {
        fs::copy(repo_config.join(file), config_dir.join(file))?;
    }
    copy_directory(
        &repo_config.join("permissions"),
        &config_dir.join("permissions"),
    )?;

    let agent_path = config_dir.join("agent.ron");
    let agent_config = fs::read_to_string(&agent_path)?;
    let skills_dir = serde_json::to_string(
        &repository_root()
            .join("skills")
            .to_string_lossy()
            .into_owned(),
    )?;
    let configured_agent = agent_config.replace(
        "skills_dir: \"../skills\"",
        &format!("skills_dir: {skills_dir}"),
    );
    anyhow::ensure!(
        configured_agent != agent_config,
        "agent skills path was not updated"
    );
    fs::write(agent_path, configured_agent)?;
    Ok(root)
}

async fn write_frame(child_stdin: &mut tokio::process::ChildStdin, frame: Value) -> Result<()> {
    child_stdin.write_all(frame.to_string().as_bytes()).await?;
    child_stdin.write_all(b"\n").await?;
    child_stdin.flush().await?;
    Ok(())
}

async fn read_rpc_response(stdout: &mut BufReader<ChildStdout>, id: u64) -> Result<Value> {
    loop {
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(10), stdout.read_line(&mut line))
            .await
            .context("ACP stdout did not produce a JSON-RPC response in time")??;
        anyhow::ensure!(
            !line.is_empty(),
            "ACP stdout closed before response id {id}"
        );
        let frame: Value = serde_json::from_str(&line)
            .with_context(|| format!("ACP stdout emitted non-JSON-RPC bytes: {line:?}"))?;
        anyhow::ensure!(
            frame.get("jsonrpc").and_then(Value::as_str) == Some("2.0"),
            "ACP stdout frame lacks the JSON-RPC version: {frame}"
        );
        if frame.get("id") == Some(&json!(id)) {
            return Ok(frame);
        }
        anyhow::ensure!(
            frame.get("method").is_some(),
            "unexpected ACP stdout frame while waiting for id {id}: {frame}"
        );
    }
}

async fn expect_success(response: Value, id: u64) -> Result<Value> {
    anyhow::ensure!(response.get("id") == Some(&json!(id)));
    if let Some(error) = response.get("error") {
        bail!("ACP request {id} failed: {error}");
    }
    Ok(response.get("result").cloned().unwrap_or(Value::Null))
}

async fn wait_for_acp_exit(mut child: Child) -> Result<()> {
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .context("ACP process did not exit after stdin detached")??;
    anyhow::ensure!(status.success(), "ACP process exited with {status}");
    Ok(())
}

async fn read_http_json(stream: &mut TcpStream) -> Result<Value> {
    let mut request = Vec::new();
    let mut chunk = [0u8; 8192];
    let header_end = loop {
        let read = stream.read(&mut chunk).await?;
        anyhow::ensure!(read > 0, "mock chat server received an incomplete request");
        request.extend_from_slice(&chunk[..read]);
        if let Some(index) = request.windows(4).position(|window| window == b"\r\n\r\n") {
            break index;
        }
    };
    let headers = String::from_utf8_lossy(&request[..header_end]);
    let content_length = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .context("mock chat request omitted Content-Length")?;
    let body_start = header_end + 4;
    while request.len() < body_start + content_length {
        let read = stream.read(&mut chunk).await?;
        anyhow::ensure!(read > 0, "mock chat server received a partial request body");
        request.extend_from_slice(&chunk[..read]);
    }
    Ok(serde_json::from_slice(
        &request[body_start..body_start + content_length],
    )?)
}

async fn write_http_json(stream: &mut TcpStream, response: Value) -> Result<()> {
    let body = response.to_string();
    stream
        .write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            )
            .as_bytes(),
        )
        .await?;
    Ok(())
}

async fn mock_tool_completion(listener: TcpListener, calls: Vec<Value>) -> Result<Value> {
    let mut first = listener.accept().await?.0;
    let first_request = read_http_json(&mut first).await?;
    write_http_json(
        &mut first,
        json!({
            "id": "mock-tool-call",
            "object": "chat.completion",
            "created": 1,
            "model": "mock",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": null, "tool_calls": calls},
                "finish_reason": "tool_calls"
            }],
        }),
    )
    .await?;
    drop(first);

    let mut second = listener.accept().await?.0;
    let second_request = read_http_json(&mut second).await?;
    anyhow::ensure!(
        first_request["messages"].is_array(),
        "first model request had no message history"
    );
    write_http_json(
        &mut second,
        json!({
            "id": "mock-tool-result",
            "object": "chat.completion",
            "created": 2,
            "model": "mock",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "finished"},
                "finish_reason": "stop"
            }],
        }),
    )
    .await?;
    Ok(second_request)
}

#[tokio::test]
async fn acp_file_and_shell_dispatch_is_bounded_and_stdout_remains_jsonrpc_only() -> Result<()> {
    let root = acp_test_root()?;
    let outside = tempfile::tempdir_in(root.path().parent().unwrap())?;
    let outside_file = outside.path().join("secret.txt");
    fs::write(&outside_file, "unchanged")?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(outside.path(), root.path().join("escape_link"))?;
    let input_file = root.path().join("input.txt");
    let output_file = root.path().join("output.txt");
    fs::write(&input_file, "before")?;
    let outside_relative = format!(
        "../{}/secret.txt",
        outside.path().file_name().unwrap().to_string_lossy()
    );
    let tool_call = |id: &str, name: &str, arguments: Value| {
        json!({
            "id": id,
            "type": "function",
            "function": {"name": name, "arguments": arguments.to_string()}
        })
    };
    let mut calls = vec![
        tool_call("read-safe", "read_file", json!({"path": input_file})),
        tool_call(
            "write-safe",
            "write_file",
            json!({"path": output_file, "content": "created"}),
        ),
        tool_call(
            "edit-safe",
            "edit_file",
            json!({"path": input_file, "old_string": "before", "new_string": "after"}),
        ),
        tool_call(
            "read-traversal",
            "read_file",
            json!({"path": outside_relative}),
        ),
        tool_call(
            "write-traversal",
            "write_file",
            json!({
                "path": format!("../{}/created.txt", outside.path().file_name().unwrap().to_string_lossy()),
                "content": "escape"
            }),
        ),
        tool_call(
            "edit-traversal",
            "edit_file",
            json!({
                "path": format!("../{}/secret.txt", outside.path().file_name().unwrap().to_string_lossy()),
                "old_string": "unchanged",
                "new_string": "changed"
            }),
        ),
        tool_call(
            "large-shell-output",
            "bash",
            json!({"command": "printf '%1000000s' x"}),
        ),
    ];
    #[cfg(unix)]
    {
        calls.push(tool_call(
            "read-symlink",
            "read_file",
            json!({"path": root.path().join("escape_link/secret.txt")}),
        ));
        calls.push(tool_call(
            "write-symlink",
            "write_file",
            json!({"path": root.path().join("escape_link/new.txt"), "content": "escape"}),
        ));
        calls.push(tool_call(
            "edit-symlink",
            "edit_file",
            json!({
                "path": root.path().join("escape_link/secret.txt"),
                "old_string": "unchanged",
                "new_string": "changed"
            }),
        ));
    }
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let mock_server = tokio::spawn(mock_tool_completion(listener, calls));

    let agent_path = root.path().join("config/agent.ron");
    let agent_config = fs::read_to_string(&agent_path)?;
    let configured_agent =
        agent_config.replace("http://localhost:11434/v1", &format!("http://{address}/v1"));
    anyhow::ensure!(
        configured_agent != agent_config
            && configured_agent.contains("\"write_file\", \"edit_file\""),
        "agent endpoint or file tools were not configured for mock test"
    );
    fs::write(agent_path, configured_agent)?;
    fs::write(
        root.path().join("config/permissions/bash.ron"),
        r#"ToolPermissionConfig(
            tool_name: "bash",
            default_behavior: Allow,
            safety_checks_enabled: false,
            rules: [PermissionRule(
                action: Allow,
                pattern: "*",
                reason: "ACP output-bound test",
            )],
        )"#,
    )?;
    for tool in ["write_file", "edit_file"] {
        fs::write(
            root.path().join(format!("config/permissions/{tool}.ron")),
            format!(
                r#"ToolPermissionConfig(
                    tool_name: "{tool}",
                    default_behavior: Allow,
                    safety_checks_enabled: false,
                    rules: [PermissionRule(
                        action: Allow,
                        pattern: "*",
                        reason: "ACP file dispatch test",
                    )],
                )"#
            ),
        )?;
    }

    let binary = std::env::var("CARGO_BIN_EXE_learn-claude-code-rs-openai-local")
        .context("Cargo did not provide the application binary path to this integration test")?;
    let mut child = Command::new(binary)
        .current_dir(root.path())
        .arg("--acp")
        .arg("--config")
        .arg(root.path().join("config/agent.ron"))
        .arg("--compaction-config")
        .arg(root.path().join("config/compaction.ron"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let mut child_stdin = child.stdin.take().context("ACP stdin was not piped")?;
    let mut stdout = BufReader::new(child.stdout.take().context("ACP stdout was not piped")?);

    write_frame(
        &mut child_stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": 1,
                "clientInfo": {"name": "output-bound-test", "version": "0.1"},
                "clientCapabilities": {}
            }
        }),
    )
    .await?;
    expect_success(read_rpc_response(&mut stdout, 1).await?, 1).await?;
    write_frame(
        &mut child_stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": {
                "cwd": root.path().display().to_string(),
                "mcpServers": []
            }
        }),
    )
    .await?;
    let session = expect_success(read_rpc_response(&mut stdout, 2).await?, 2).await?;
    let session_id = session
        .get("sessionId")
        .and_then(Value::as_str)
        .context("ACP session/new response omitted sessionId")?;

    write_frame(
        &mut child_stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/prompt",
            "params": {
                "sessionId": session_id,
                "prompt": [{"type": "text", "text": "Run the configured shell tool."}]
            }
        }),
    )
    .await?;
    let prompt_response = expect_success(read_rpc_response(&mut stdout, 3).await?, 3).await?;
    anyhow::ensure!(
        prompt_response.get("stopReason").is_some(),
        "ACP prompt did not return a stop reason"
    );

    let model_request = tokio::time::timeout(Duration::from_secs(10), mock_server)
        .await
        .context("mock chat server did not observe the tool result")???;
    let tool_results = model_request["messages"]
        .as_array()
        .context("second model request omitted messages")?
        .iter()
        .filter(|message| message["role"] == "tool")
        .map(|message| {
            (
                message["tool_call_id"].as_str().unwrap_or_default(),
                message["content"].as_str().unwrap_or_default(),
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    anyhow::ensure!(tool_results["read-safe"].contains("before"));
    anyhow::ensure!(tool_results["write-safe"].contains("written"));
    anyhow::ensure!(tool_results["edit-safe"].contains("edited"));
    anyhow::ensure!(tool_results["read-traversal"].contains("outside the session workspace"));
    anyhow::ensure!(tool_results["write-traversal"].contains("outside the session workspace"));
    anyhow::ensure!(tool_results["edit-traversal"].contains("outside the session workspace"));
    #[cfg(unix)]
    for id in ["read-symlink", "write-symlink", "edit-symlink"] {
        anyhow::ensure!(
            tool_results[id].contains("outside the session workspace"),
            "{id} did not reject symlink escape"
        );
    }
    anyhow::ensure!(tool_results["large-shell-output"].len() <= 64 * 1024);
    anyhow::ensure!(tool_results["large-shell-output"].contains("[truncated at 64 KiB]"));
    anyhow::ensure!(fs::read_to_string(&input_file)? == "after");
    anyhow::ensure!(fs::read_to_string(&output_file)? == "created");
    anyhow::ensure!(fs::read_to_string(&outside_file)? == "unchanged");
    anyhow::ensure!(!outside.path().join("created.txt").exists());
    #[cfg(unix)]
    anyhow::ensure!(!outside.path().join("new.txt").exists());

    write_frame(
        &mut child_stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "session/close",
            "params": {"sessionId": session_id}
        }),
    )
    .await?;
    expect_success(read_rpc_response(&mut stdout, 4).await?, 4).await?;
    drop(child_stdin);
    let mut trailing_stdout = String::new();
    tokio::time::timeout(
        Duration::from_secs(10),
        stdout.read_to_string(&mut trailing_stdout),
    )
    .await
    .context("ACP stdout did not close after stdin detached")??;
    for line in trailing_stdout.lines() {
        let frame: Value = serde_json::from_str(line)
            .with_context(|| format!("ACP stdout emitted non-JSON-RPC bytes: {line:?}"))?;
        anyhow::ensure!(
            frame.get("jsonrpc").and_then(Value::as_str) == Some("2.0"),
            "ACP stdout frame lacks the JSON-RPC version: {frame}"
        );
    }
    wait_for_acp_exit(child).await
}

#[tokio::test]
async fn otel_cross_cutting_acp_stdout_and_close_session_are_jsonrpc_only() -> Result<()> {
    let root = acp_test_root()?;
    let binary = std::env::var("CARGO_BIN_EXE_learn-claude-code-rs-openai-local")
        .context("Cargo did not provide the application binary path to this integration test")?;
    let mut child = Command::new(binary)
        .current_dir(root.path())
        .arg("--acp")
        .arg("--config")
        .arg(root.path().join("config/agent.ron"))
        .arg("--compaction-config")
        .arg(root.path().join("config/compaction.ron"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let mut child_stdin = child.stdin.take().context("ACP stdin was not piped")?;
    let mut stdout = BufReader::new(child.stdout.take().context("ACP stdout was not piped")?);

    write_frame(
        &mut child_stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": 1,
                "clientInfo": {"name": "cross-cutting-test", "version": "0.1"},
                "clientCapabilities": {}
            }
        }),
    )
    .await?;
    let initialize = expect_success(read_rpc_response(&mut stdout, 1).await?, 1).await?;
    anyhow::ensure!(initialize.get("agentInfo").is_some());

    write_frame(
        &mut child_stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": {
                "cwd": root.path().display().to_string(),
                "mcpServers": []
            }
        }),
    )
    .await?;
    let session = expect_success(read_rpc_response(&mut stdout, 2).await?, 2).await?;
    let session_id = session
        .get("sessionId")
        .and_then(Value::as_str)
        .context("ACP session/new response omitted sessionId")?;

    write_frame(
        &mut child_stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/close",
            "params": {"sessionId": session_id}
        }),
    )
    .await?;
    let _close = expect_success(read_rpc_response(&mut stdout, 3).await?, 3).await?;
    drop(child_stdin);
    let mut trailing_stdout = String::new();
    tokio::time::timeout(
        Duration::from_secs(10),
        stdout.read_to_string(&mut trailing_stdout),
    )
    .await
    .context("ACP stdout did not close after stdin detached")??;
    for line in trailing_stdout.lines() {
        let frame: Value = serde_json::from_str(line)
            .with_context(|| format!("ACP stdout emitted non-JSON-RPC bytes: {line:?}"))?;
        anyhow::ensure!(
            frame.get("jsonrpc").and_then(Value::as_str) == Some("2.0"),
            "ACP stdout frame lacks the JSON-RPC version: {frame}"
        );
    }
    wait_for_acp_exit(child).await
}

#[test]
fn otel_cross_cutting_s17_s18_s19_flows_have_no_console_print_macros() {
    let flow_sources = [
        include_str!("../src/acp.rs"),
        include_str!("../src/teams/worker.rs"),
        include_str!("../src/teams/worktree.rs"),
        include_str!("../src/tasks/mod.rs"),
        include_str!("../src/hooks/dispatcher.rs"),
        include_str!("../src/mcp/router.rs"),
    ];
    for source in flow_sources {
        assert!(!source.contains("println!("), "flow source uses println!");
        assert!(!source.contains("eprintln!("), "flow source uses eprintln!");
    }
}
