use std::{
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use s20_tool_refactor::{ToolContext, ToolRisk, ToonToolInput};
use serde::{Deserialize, Serialize};
use tokio::{
    fs::{self, OpenOptions},
    io::{AsyncReadExt, AsyncWriteExt},
};
use tracing::instrument;

use crate::{
    teams::worktree::resolve_contained_lane_path,
    types::{parse_toon_field, toon_table},
};

use super::ToonTool;

/// Typed input payload for [`ReadFileTool`], derived via [`ToonToolInput`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToonToolInput)]
#[tool_input(name = "read_file", risk = "Read")]
pub struct ReadFileInput {
    /// Relative or workspace-contained path to read.
    pub path: String,
}

/// Typed input payload for [`WriteFileTool`], derived via [`ToonToolInput`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToonToolInput)]
#[tool_input(name = "write_file", risk = "Write")]
pub struct WriteFileInput {
    /// Relative or workspace-contained path to write.
    pub path: String,
    /// Full UTF-8 text content to write atomically.
    pub content: String,
}

/// Typed input payload for [`EditFileTool`], derived via [`ToonToolInput`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToonToolInput)]
#[tool_input(name = "edit_file", risk = "Write")]
pub struct EditFileInput {
    /// Relative or workspace-contained path to edit.
    pub path: String,
    /// Exact existing substring to replace (must occur once).
    pub old_string: String,
    /// Replacement substring.
    pub new_string: String,
}

const MAX_FILE_OUTPUT_BYTES: usize = 64 * 1024;
const TRUNCATION_MARKER: &str = "\n...[truncated; file output limited to fit 64 KiB]";
static TEMP_FILE_SEQUENCE: AtomicU64 = AtomicU64::new(0);

pub struct ReadFileTool;

#[async_trait]
impl ToonTool for ReadFileTool {
    fn name(&self) -> &'static str {
        ReadFileInput::tool_name()
    }

    fn description(&self) -> &'static str {
        "Read a UTF-8 file and return its path and bounded contents."
    }

    fn parameters_signature(&self) -> &'static str {
        ReadFileInput::parameters_signature()
    }

    fn result_signature(&self) -> &'static str {
        "read_result[1]{path,content}:"
    }

    fn risk(&self) -> ToolRisk {
        ReadFileInput::risk()
    }

    #[instrument(name = "tool.file.read", skip(self, payload))]
    async fn execute(&self, payload: &str) -> Result<String> {
        let requested_path = parse_toon_field(payload, self.name(), "path")?;
        let path = resolve_file_path(&requested_path, false).await?;
        let file = fs::File::open(&path)
            .await
            .with_context(|| format!("Failed to open file {}", path.display()))?;
        let mut bytes = Vec::with_capacity(MAX_FILE_OUTPUT_BYTES + 4);
        file.take((MAX_FILE_OUTPUT_BYTES + 4) as u64)
            .read_to_end(&mut bytes)
            .await
            .with_context(|| format!("Failed to read file {}", path.display()))?;
        let truncated = bytes.len() > MAX_FILE_OUTPUT_BYTES;
        bytes.truncate(MAX_FILE_OUTPUT_BYTES);
        let content = match String::from_utf8(bytes) {
            Ok(content) => content,
            Err(error) if truncated && error.utf8_error().error_len().is_none() => {
                let valid_up_to = error.utf8_error().valid_up_to();
                String::from_utf8_lossy(&error.into_bytes()[..valid_up_to]).into_owned()
            }
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("File {} is not valid UTF-8", path.display()));
            }
        };
        Ok(bounded_read_result(&path, &content, truncated))
    }
}

pub struct WriteFileTool;

#[async_trait]
impl ToonTool for WriteFileTool {
    fn name(&self) -> &'static str {
        WriteFileInput::tool_name()
    }

    fn description(&self) -> &'static str {
        "Atomically create or replace a UTF-8 text file."
    }

    fn parameters_signature(&self) -> &'static str {
        WriteFileInput::parameters_signature()
    }

    fn result_signature(&self) -> &'static str {
        "write_result[1]{path,status}:"
    }

    fn risk(&self) -> ToolRisk {
        WriteFileInput::risk()
    }

    #[instrument(name = "tool.file.write", skip(self, payload))]
    async fn execute(&self, payload: &str) -> Result<String> {
        let requested_path = parse_toon_field(payload, self.name(), "path")?;
        let content = parse_toon_field(payload, self.name(), "content")?;
        let path = resolve_file_path(&requested_path, true).await?;
        atomic_replace(&path, content.as_bytes()).await?;
        Ok(toon_table(
            "write_result",
            &["path", "status"],
            &[path.to_string_lossy().into_owned(), "written".to_owned()],
        ))
    }
}

pub struct EditFileTool;

#[async_trait]
impl ToonTool for EditFileTool {
    fn name(&self) -> &'static str {
        EditFileInput::tool_name()
    }

    fn description(&self) -> &'static str {
        "Atomically replace exactly one occurrence of text in a UTF-8 file."
    }

    fn parameters_signature(&self) -> &'static str {
        EditFileInput::parameters_signature()
    }

    fn result_signature(&self) -> &'static str {
        "edit_result[1]{path,status}:"
    }

    fn risk(&self) -> ToolRisk {
        EditFileInput::risk()
    }

    #[instrument(name = "tool.file.edit", skip(self, payload))]
    async fn execute(&self, payload: &str) -> Result<String> {
        let requested_path = parse_toon_field(payload, self.name(), "path")?;
        let old_string = parse_toon_field(payload, self.name(), "old_string")?;
        let new_string = parse_toon_field(payload, self.name(), "new_string")?;
        if old_string.is_empty() {
            bail!("edit_file old_string must not be empty");
        }
        let path = resolve_file_path(&requested_path, false).await?;
        let original = fs::read_to_string(&path)
            .await
            .with_context(|| format!("Failed to read file {}", path.display()))?;
        let mut matches = original.match_indices(&old_string);
        let Some((start, _)) = matches.next() else {
            bail!("edit_file old_string was not found in {}", path.display());
        };
        if matches.next().is_some() {
            bail!(
                "edit_file old_string must match exactly once in {}",
                path.display()
            );
        }
        let end = start + old_string.len();
        let mut edited =
            String::with_capacity(original.len() - old_string.len() + new_string.len());
        edited.push_str(&original[..start]);
        edited.push_str(&new_string);
        edited.push_str(&original[end..]);
        atomic_replace(&path, edited.as_bytes()).await?;
        Ok(toon_table(
            "edit_result",
            &["path", "status"],
            &[path.to_string_lossy().into_owned(), "edited".to_owned()],
        ))
    }
}

tokio::task_local! {
    static TASK_WORKSPACE_ROOT: Option<PathBuf>;
}

pub(crate) async fn with_workspace_root<F: std::future::Future>(
    root: Option<PathBuf>,
    fut: F,
) -> F::Output {
    TASK_WORKSPACE_ROOT.scope(root, fut).await
}

pub(crate) async fn resolve_file_path_for_context(
    requested: &str,
    context: &ToolContext,
    allow_missing: bool,
) -> Result<PathBuf> {
    if let (Some(lane_root), Some(lane)) = (
        context.worktree_lane_root.as_deref(),
        context.worktree_lane.as_deref(),
    ) {
        let lane_dir = resolve_contained_lane_path(lane_root, lane)?;
        return resolve_file_path_under_root(requested, Some(&lane_dir), allow_missing).await;
    }
    if let Some(workspace_root) = context.workspace_root.as_deref() {
        return resolve_file_path_under_root(requested, Some(workspace_root), allow_missing).await;
    }
    resolve_file_path(requested, allow_missing).await
}

async fn resolve_file_path(requested: &str, allow_missing: bool) -> Result<PathBuf> {
    let root = TASK_WORKSPACE_ROOT
        .try_with(Clone::clone)
        .ok()
        .flatten()
        .or_else(crate::acp::current_session_cwd);
    resolve_file_path_under_root(requested, root.as_deref(), allow_missing).await
}

async fn resolve_file_path_under_root(
    requested: &str,
    root: Option<&Path>,
    allow_missing: bool,
) -> Result<PathBuf> {
    let requested = PathBuf::from(requested);
    let Some(root) = root else {
        return Ok(requested);
    };
    let root = fs::canonicalize(root)
        .await
        .with_context(|| format!("Failed to resolve workspace root {}", root.display()))?;
    let candidate = if requested.is_absolute() {
        requested
    } else {
        root.join(requested)
    };
    let resolved = match fs::canonicalize(&candidate).await {
        Ok(path) => path,
        Err(error) if allow_missing && error.kind() == std::io::ErrorKind::NotFound => {
            let parent = candidate
                .parent()
                .context("File path must include a parent directory")?;
            let parent = fs::canonicalize(parent).await.with_context(|| {
                format!(
                    "Failed to resolve file parent directory {}",
                    parent.display()
                )
            })?;
            let name = candidate
                .file_name()
                .context("File path must include a file name")?;
            parent.join(name)
        }
        Err(error) => {
            return Err(error)
                .with_context(|| format!("Failed to resolve file path {}", candidate.display()));
        }
    };
    if !resolved.starts_with(&root) {
        bail!(
            "ACP file access is outside the session workspace: {}",
            resolved.display()
        );
    }
    Ok(resolved)
}

async fn atomic_replace(path: &Path, contents: &[u8]) -> Result<()> {
    let parent = path
        .parent()
        .context("Atomic file replacement requires a parent directory")?;
    let name = path
        .file_name()
        .context("Atomic file replacement requires a file name")?
        .to_string_lossy();
    let mut temporary_path = None;
    let mut temporary_file = None;
    for _ in 0..32 {
        let sequence = TEMP_FILE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!(".{name}.{}.{}.tmp", std::process::id(), sequence));
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        match options.open(&candidate).await {
            Ok(file) => {
                temporary_path = Some(candidate);
                temporary_file = Some(file);
                break;
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => {
                return Err(error).with_context(|| {
                    format!("Failed to create temporary file beside {}", path.display())
                });
            }
        }
    }
    let temporary_path = temporary_path.context("Could not allocate a unique temporary file")?;
    let mut temporary_file = temporary_file.context("Temporary file handle was not created")?;
    let replacement = async {
        temporary_file.write_all(contents).await?;
        temporary_file.sync_all().await?;
        drop(temporary_file);
        fs::rename(&temporary_path, path).await
    }
    .await;
    if let Err(error) = replacement {
        let cleanup = fs::remove_file(&temporary_path).await;
        return match cleanup {
            Ok(()) => Err(error).with_context(|| {
                format!("Failed to atomically replace file {}", path.display())
            }),
            Err(cleanup_error) if cleanup_error.kind() == std::io::ErrorKind::NotFound => {
                Err(error).with_context(|| {
                    format!("Failed to atomically replace file {}", path.display())
                })
            }
            Err(cleanup_error) => Err(error).with_context(|| {
                format!(
                    "Failed to atomically replace file {}; temporary cleanup also failed: {cleanup_error}",
                    path.display()
                )
            }),
        };
    }
    Ok(())
}

fn bounded_read_result(path: &Path, content: &str, was_truncated: bool) -> String {
    let boundaries = content
        .char_indices()
        .map(|(index, _)| index)
        .chain(std::iter::once(content.len()))
        .collect::<Vec<_>>();
    let mut low = 0;
    let mut high = boundaries.len() - 1;
    let mut best = None;
    while low <= high {
        let middle = low + (high - low) / 2;
        let end = boundaries[middle];
        let truncated = was_truncated || end < content.len();
        let mut selected = content[..end].to_owned();
        if truncated {
            selected.push_str(TRUNCATION_MARKER);
        }
        let output = toon_table(
            "read_result",
            &["path", "content"],
            &[path.to_string_lossy().into_owned(), selected],
        );
        if output.len() <= MAX_FILE_OUTPUT_BYTES {
            best = Some(output);
            low = middle + 1;
        } else if middle == 0 {
            break;
        } else {
            high = middle - 1;
        }
    }
    best.unwrap_or_else(|| {
        toon_table(
            "read_result",
            &["path", "content"],
            &[
                path.to_string_lossy().into_owned(),
                TRUNCATION_MARKER.to_owned(),
            ],
        )
    })
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::{
        EditFileTool, ReadFileTool, WriteFileTool, atomic_replace, resolve_file_path_under_root,
    };
    use crate::tools::ToonTool;

    #[cfg(unix)]
    #[tokio::test]
    async fn session_file_resolution_rejects_parent_and_symlink_escapes() {
        use std::os::unix::fs::symlink;

        let workspace = tempfile::tempdir().unwrap();
        let outside_file = workspace.path().parent().unwrap().join(format!(
            "{}-outside-secret.txt",
            workspace.path().file_name().unwrap().to_string_lossy()
        ));
        fs::write(&outside_file, "secret").unwrap();
        let traversal = format!("../{}", outside_file.file_name().unwrap().to_string_lossy());
        let symlink_escape = format!(
            "linked/{}",
            outside_file.file_name().unwrap().to_string_lossy()
        );
        symlink(
            outside_file.parent().unwrap(),
            workspace.path().join("linked"),
        )
        .unwrap();

        for path in [traversal.as_str(), symlink_escape.as_str()] {
            let error = resolve_file_path_under_root(path, Some(workspace.path()), false)
                .await
                .unwrap_err();
            assert!(
                error.to_string().contains("outside the session workspace"),
                "{path}: {error:#}"
            );
        }
        assert!(
            resolve_file_path_under_root("linked/new.txt", Some(workspace.path()), true)
                .await
                .unwrap_err()
                .to_string()
                .contains("outside the session workspace")
        );
        assert_eq!(fs::read_to_string(&outside_file).unwrap(), "secret");
        fs::remove_file(outside_file).unwrap();
    }

    #[tokio::test]
    async fn workspace_root_context_rejects_traversal_and_outside_absolute_paths() {
        let workspace = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let outside_file = outside.path().join("secret.txt");
        fs::write(&outside_file, "top-secret").unwrap();

        let ctx = super::ToolContext::default().with_workspace_root(workspace.path());
        let rel_err = super::resolve_file_path_for_context("../secret.txt", &ctx, false)
            .await
            .unwrap_err();
        assert!(
            rel_err
                .to_string()
                .contains("outside the session workspace")
                || rel_err.to_string().contains("Failed to resolve"),
            "unexpected error: {rel_err:#}"
        );

        let abs_err =
            super::resolve_file_path_for_context(outside_file.to_str().unwrap(), &ctx, false)
                .await
                .unwrap_err();
        assert!(
            abs_err
                .to_string()
                .contains("outside the session workspace")
        );

        let inside_path = super::resolve_file_path_for_context("ok.txt", &ctx, true)
            .await
            .unwrap();
        assert!(inside_path.starts_with(fs::canonicalize(workspace.path()).unwrap()));
    }

    #[tokio::test]
    async fn atomic_write_failure_preserves_destination_and_cleans_temporary_file() {
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("destination");
        fs::create_dir(&destination).unwrap();
        fs::write(destination.join("sentinel"), "original").unwrap();

        assert!(atomic_replace(&destination, b"replacement").await.is_err());
        assert_eq!(
            fs::read_to_string(destination.join("sentinel")).unwrap(),
            "original"
        );
        assert_eq!(
            fs::read_dir(directory.path()).unwrap().count(),
            1,
            "failed atomic replacement must remove its temporary file"
        );
    }

    #[tokio::test]
    async fn write_and_edit_dispatch_round_trip_and_ambiguous_edit_is_unchanged() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.txt");
        let write = WriteFileTool
            .execute(
                &serde_json::json!({
                    "path": path,
                    "content": "before value"
                })
                .to_string(),
            )
            .await
            .unwrap();
        assert!(write.contains("written"));

        EditFileTool
            .execute(
                &serde_json::json!({
                    "path": path,
                    "old_string": "before",
                    "new_string": "after"
                })
                .to_string(),
            )
            .await
            .unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "after value");

        fs::write(&path, "repeat repeat").unwrap();
        assert!(
            EditFileTool
                .execute(
                    &serde_json::json!({
                        "path": path,
                        "old_string": "repeat",
                        "new_string": "changed"
                    })
                    .to_string()
                )
                .await
                .is_err()
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), "repeat repeat");
    }

    #[tokio::test]
    async fn read_file_output_is_bounded_and_utf8_safe() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("large.txt");
        fs::write(&path, format!("{}{}", "é".repeat(40_000), "tail")).unwrap();

        let output = ReadFileTool
            .execute(&serde_json::json!({"path": path}).to_string())
            .await
            .unwrap();
        assert!(output.len() <= 64 * 1024);
        assert!(output.contains("[truncated; file output limited to fit 64 KiB]"));
        assert!(std::str::from_utf8(output.as_bytes()).is_ok());
    }
}
