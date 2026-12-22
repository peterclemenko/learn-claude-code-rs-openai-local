use std::{process::Stdio, sync::Arc, time::Duration};

use anyhow::{Context, Result, bail};
use rmcp::{
    RoleClient, ServiceExt,
    model::{CallToolRequestParams, Tool},
    service::RunningService,
    transport::child_process::TokioChildProcess,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
};

use super::manifest::McpServerConfig;

pub(crate) struct McpClient {
    service: Arc<RunningService<RoleClient, ()>>,
    tools: Vec<Tool>,
    call_timeout: Duration,
}

impl McpClient {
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

    pub(crate) fn tools(&self) -> &[Tool] {
        &self.tools
    }

    pub(crate) async fn call(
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
