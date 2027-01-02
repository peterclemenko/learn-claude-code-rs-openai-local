use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use s20_tool_refactor::{ToolRisk, ToonToolInput};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
};
use tracing::instrument;

use crate::types::{parse_toon_field, toon_string};

use super::ToonTool;

/// Typed input payload for [`BashTool`], derived via [`ToonToolInput`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToonToolInput)]
#[tool_input(name = "bash", risk = "High")]
pub struct BashInput {
    /// Shell command string to execute.
    pub command: String,
}

const MAX_COMMAND_OUTPUT_BYTES: usize = 64 * 1024;
const OUTPUT_TRUNCATION_MARKER: &str = "...[truncated at 64 KiB]";
const DEFAULT_BASH_TIMEOUT: Duration = Duration::from_secs(120);

pub struct BashTool;

impl BashTool {
    async fn execute_with_timeout(&self, payload: &str, timeout: Duration) -> Result<String> {
        let command = parse_toon_field(payload, self.name(), "command")?;
        let mut process = Command::new("bash");
        process.arg("-lc").arg(command);
        process.stdout(std::process::Stdio::piped());
        process.stderr(std::process::Stdio::piped());
        process.kill_on_drop(true);
        if let Some(cwd) = crate::acp::current_session_cwd() {
            process.current_dir(cwd);
        }
        let mut child = process.spawn()?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow::anyhow!("Bash child stdout was not captured"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| anyhow::anyhow!("Bash child stderr was not captured"))?;
        let run = async {
            let ((stdout, stdout_truncated), (stderr, stderr_truncated)) =
                tokio::try_join!(read_bounded(stdout), read_bounded(stderr))?;
            let status = child.wait().await?;
            Ok::<_, anyhow::Error>((stdout, stdout_truncated, stderr, stderr_truncated, status))
        };
        let (stdout, stdout_truncated, stderr, stderr_truncated, status) =
            tokio::time::timeout(timeout, run).await.with_context(|| {
                format!("Bash command timed out after {}s", timeout.as_secs())
            })??;
        let exit_code = status.code().unwrap_or(-1).to_string();

        Ok(bounded_command_result(
            &exit_code,
            &stdout,
            &stderr,
            stdout_truncated,
            stderr_truncated,
        ))
    }
}

#[async_trait]
impl ToonTool for BashTool {
    fn name(&self) -> &'static str {
        BashInput::tool_name()
    }

    fn description(&self) -> &'static str {
        "Run a shell command and return its exit code and bounded stdout/stderr."
    }

    fn parameters_signature(&self) -> &'static str {
        BashInput::parameters_signature()
    }

    fn result_signature(&self) -> &'static str {
        "exec_result[1]{exit_code,stdout,stderr}:"
    }

    fn risk(&self) -> ToolRisk {
        BashInput::risk()
    }

    #[instrument(name = "tool.bash.execute", skip(self, payload))]
    async fn execute(&self, payload: &str) -> Result<String> {
        self.execute_with_timeout(payload, DEFAULT_BASH_TIMEOUT)
            .await
    }
}

async fn read_bounded<R: AsyncRead + Unpin>(mut reader: R) -> Result<(Vec<u8>, bool)> {
    let mut captured = Vec::with_capacity(MAX_COMMAND_OUTPUT_BYTES);
    let mut chunk = [0u8; 8192];
    let mut truncated = false;
    loop {
        let read = reader.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        let remaining = MAX_COMMAND_OUTPUT_BYTES.saturating_sub(captured.len());
        let keep = read.min(remaining);
        captured.extend_from_slice(&chunk[..keep]);
        truncated |= keep < read;
    }
    Ok((captured, truncated))
}

fn bounded_command_result(
    exit_code: &str,
    stdout: &[u8],
    stderr: &[u8],
    stdout_was_truncated: bool,
    stderr_was_truncated: bool,
) -> String {
    let stdout = String::from_utf8_lossy(stdout);
    let stderr = String::from_utf8_lossy(stderr);
    let mut budget = stdout
        .len()
        .saturating_add(stderr.len())
        .min(MAX_COMMAND_OUTPUT_BYTES);
    loop {
        let stdout_budget = budget.div_ceil(2).min(stdout.len());
        let stderr_budget = budget.saturating_sub(stdout_budget).min(stderr.len());
        let stdout_budget = stdout_budget.saturating_add(
            budget
                .saturating_sub(stdout_budget)
                .saturating_sub(stderr_budget)
                .min(stdout.len().saturating_sub(stdout_budget)),
        );
        let stdout_end = char_boundary_at_or_before(&stdout, stdout_budget);
        let stderr_end = char_boundary_at_or_before(
            &stderr,
            budget.saturating_sub(stdout_end).min(stderr.len()),
        );
        let stdout_truncated = stdout_was_truncated || stdout_end < stdout.len();
        let stderr_truncated = stderr_was_truncated || stderr_end < stderr.len();
        let mut bounded_stdout = stdout[..stdout_end].to_owned();
        let mut bounded_stderr = stderr[..stderr_end].to_owned();
        if stdout_truncated {
            bounded_stdout.push_str(OUTPUT_TRUNCATION_MARKER);
        }
        if stderr_truncated {
            bounded_stderr.push_str(OUTPUT_TRUNCATION_MARKER);
        }
        let output = format!(
            "{}\n{exit_code},{},{}",
            BashTool.result_signature(),
            toon_string(&bounded_stdout),
            toon_string(&bounded_stderr)
        );
        if output.len() <= MAX_COMMAND_OUTPUT_BYTES || budget == 0 {
            return output;
        }
        budget /= 2;
    }
}

fn char_boundary_at_or_before(value: &str, requested: usize) -> usize {
    let mut boundary = requested.min(value.len());
    while !value.is_char_boundary(boundary) {
        boundary -= 1;
    }
    boundary
}

#[cfg(test)]
mod tests {
    use crate::tools::ToonTool;

    use super::{BashTool, MAX_COMMAND_OUTPUT_BYTES};

    #[tokio::test]
    async fn shell_dispatch_bounds_large_output_and_preserves_result_format() {
        let result = BashTool
            .execute(r#"{"command":"printf '%100000s' x"}"#)
            .await
            .unwrap();
        assert!(result.starts_with("exec_result[1]{exit_code,stdout,stderr}:\n0,"));
        assert!(result.len() <= MAX_COMMAND_OUTPUT_BYTES);
        assert!(result.contains("[truncated at 64 KiB]"));
        assert!(result.ends_with(",\"\""));
    }

    #[tokio::test]
    async fn shell_dispatch_drains_and_bounds_stdout_and_stderr_together() {
        let result = BashTool
            .execute(
                r#"{"command":"printf 'out'; printf '%100000s' x; printf 'err' >&2; printf '%100000s' x >&2"}"#,
            )
            .await
            .unwrap();
        assert!(result.len() <= MAX_COMMAND_OUTPUT_BYTES);
        assert!(result.matches("[truncated at 64 KiB]").count() >= 2);
        assert!(result.contains("out"));
        assert!(result.contains("err"));
    }

    #[tokio::test]
    async fn bash_tool_times_out_hanging_commands() {
        let err = BashTool
            .execute_with_timeout(
                r#"{"command":"sleep 5"}"#,
                std::time::Duration::from_millis(100),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("timed out"));
    }

    #[test]
    fn output_truncation_keeps_multibyte_utf8_and_toon_structure_valid() {
        let output = super::bounded_command_result(
            "0",
            "é".repeat(MAX_COMMAND_OUTPUT_BYTES).as_bytes(),
            &[],
            false,
            false,
        );
        assert!(output.len() <= MAX_COMMAND_OUTPUT_BYTES);
        assert!(std::str::from_utf8(output.as_bytes()).is_ok());
        assert!(output.contains("[truncated at 64 KiB]"));
        assert!(output.starts_with("exec_result[1]{exit_code,stdout,stderr}:\n0,"));
        assert!(output.ends_with(",\"\""));
    }
}
