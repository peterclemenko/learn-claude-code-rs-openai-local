#[cfg(feature = "mcp-stdio")]
use std::process::Stdio;
use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
#[cfg(feature = "mcp-stdio")]
use rmcp::transport::child_process::TokioChildProcess;
use rmcp::{
    RoleClient, ServiceExt,
    model::{CallToolRequestParams, Tool},
    service::RunningService,
};
#[cfg(feature = "mcp-stdio")]
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
};

use super::manifest::McpServerConfig;

#[async_trait]
pub(crate) trait McpToolClient: Send + Sync {
    fn tools(&self) -> &[Tool];

    async fn call(
        &self,
        tool: &str,
        arguments: serde_json::Map<String, serde_json::Value>,
    ) -> Result<serde_json::Value>;
}

pub(crate) struct McpClient {
    service: Arc<RunningService<RoleClient, ()>>,
    tools: Vec<Tool>,
    call_timeout: Duration,
}

impl McpClient {
    #[cfg(feature = "mcp-stdio")]
    pub(crate) async fn try_new(config: &McpServerConfig) -> Result<Self> {
        let connect_timeout = Duration::from_secs(config.connect_timeout_secs);
        tokio::time::timeout(connect_timeout, async {
            let mut command = Command::new(&config.command);
            command
                .args(&config.args)
                .envs(&config.env)
                .kill_on_drop(true);
            let (transport, stderr) = TokioChildProcess::builder(command)
                .stderr(Stdio::piped())
                .spawn()
                .with_context(|| format!("Failed to spawn MCP server '{}'", config.name))?;
            if let Some(stderr) = stderr {
                let server = config.name.clone();
                tokio::spawn(async move {
                    let mut lines = BufReader::new(stderr).lines();
                    loop {
                        match lines.next_line().await {
                            Ok(Some(line)) => {
                                tracing::debug!(
                                    target: "mcp.server",
                                    mcp_server = %server,
                                    mcp_stderr = %line,
                                    "MCP child stderr"
                                );
                            }
                            Ok(None) => break,
                            Err(error) => {
                                tracing::warn!(
                                    target: "mcp.server",
                                    mcp_server = %server,
                                    error = %error,
                                    "Failed to read MCP child stderr"
                                );
                                break;
                            }
                        }
                    }
                });
            }

            let service = ()
                .serve(transport)
                .await
                .with_context(|| format!("Failed to initialize MCP server '{}'", config.name))?;
            let tools = service
                .peer()
                .list_tools(None)
                .await
                .with_context(|| format!("MCP server '{}' tools/list failed", config.name))?
                .tools;

            Ok(Self {
                service: Arc::new(service),
                tools,
                call_timeout: Duration::from_secs(config.call_timeout_secs),
            })
        })
        .await
        .map_err(|_| anyhow::anyhow!("MCP server '{}' connection timed out", config.name))?
    }

    async fn call_tool(
        &self,
        tool: &str,
        arguments: serde_json::Map<String, serde_json::Value>,
    ) -> Result<serde_json::Value> {
        let result = tokio::time::timeout(
            self.call_timeout,
            self.service
                .peer()
                .call_tool(CallToolRequestParams::new(tool.to_owned()).with_arguments(arguments)),
        )
        .await
        .map_err(|_| anyhow::anyhow!("MCP tool '{tool}' call timed out"))?
        .with_context(|| format!("MCP tool '{tool}' call failed"))?;
        if result.is_error == Some(true) {
            bail!(
                "MCP tool '{tool}' returned an error: {}",
                serde_json::to_string(&result.content)?
            );
        }
        serde_json::to_value(result).context("Failed to serialize MCP tool result")
    }
}

#[async_trait]
impl McpToolClient for McpClient {
    fn tools(&self) -> &[Tool] {
        &self.tools
    }

    async fn call(
        &self,
        tool: &str,
        arguments: serde_json::Map<String, serde_json::Value>,
    ) -> Result<serde_json::Value> {
        self.call_tool(tool, arguments).await
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::{collections::BTreeMap, path::Path, time::Duration};

    use super::*;

    #[tokio::test]
    async fn timed_out_stdio_handshake_reaps_the_child_process() {
        let directory = tempfile::tempdir().unwrap();
        let pid_file = directory.path().join("mcp-child.pid");
        let config = McpServerConfig {
            name: "stuck".to_owned(),
            enabled: true,
            command: "/bin/sh".to_owned(),
            args: vec![
                "-c".to_owned(),
                "printf '%s\\n' \"$$\" > \"$MCP_PID_FILE\"; exec sleep 30".to_owned(),
            ],
            env: BTreeMap::from([("MCP_PID_FILE".to_owned(), pid_file.display().to_string())]),
            connect_timeout_secs: 1,
            call_timeout_secs: 1,
            max_concurrency: 1,
            max_failures: 1,
            quarantine_backoff_secs: 1,
            risk_default: super::super::manifest::McpRisk::High,
        };

        let result = McpClient::try_new(&config).await;
        let error = match result {
            Ok(_) => panic!("non-responsive child unexpectedly completed MCP initialization"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("connection timed out"));

        let child_pid = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Ok(pid) = std::fs::read_to_string(&pid_file)
                    && let Ok(pid) = pid.trim().parse::<u32>()
                {
                    break pid;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("MCP child did not start");
        tokio::time::timeout(Duration::from_secs(3), async {
            while Path::new("/proc").join(child_pid.to_string()).exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("MCP child process remained after its client transport was dropped");
    }
}
