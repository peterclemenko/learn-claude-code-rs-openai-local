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
