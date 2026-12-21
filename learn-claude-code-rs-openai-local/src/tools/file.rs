use anyhow::Result;
use async_trait::async_trait;
use std::path::PathBuf;

use tokio::fs;
use tracing::instrument;

use crate::types::{parse_toon_field, toon_table};

use super::ToonTool;

pub struct ReadFileTool;

#[async_trait]
impl ToonTool for ReadFileTool {
    fn name(&self) -> &'static str {
        "read_file"
    }

    fn description(&self) -> &'static str {
        "Read a UTF-8 file and return its path and contents."
    }

    fn parameters_signature(&self) -> &'static str {
        "read_file[1]{path}:"
    }

    fn result_signature(&self) -> &'static str {
        "read_result[1]{path,content}:"
    }

    #[instrument(name = "tool.file.read", skip(self, payload))]
    async fn execute(&self, payload: &str) -> Result<String> {
        let requested_path = parse_toon_field(payload, self.name(), "path")?;
        let path = if let Some(cwd) = crate::acp::current_session_cwd() {
            let path = PathBuf::from(&requested_path);
            let resolved = if path.is_absolute() {
                path
            } else {
                cwd.join(path)
            };
            let canonical = resolved.canonicalize()?;
            if !canonical.starts_with(&cwd) {
                anyhow::bail!(
                    "ACP file access is outside the session workspace: {}",
                    canonical.display()
                );
            }
            canonical.to_string_lossy().into_owned()
        } else {
            requested_path
        };
        let content = fs::read_to_string(&path).await?;
        Ok(toon_table(
            "read_result",
            &["path", "content"],
            &[path, content],
        ))
    }
}
