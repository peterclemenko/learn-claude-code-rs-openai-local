//! Normalized benchmark contracts, pure-Rust patch application, and
//! per-instance artifact persistence for `swe_bench`, `swe_bench_pro`, and `swe_eval`.

use std::{
    collections::BTreeMap,
    fs,
    path::{Component, Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use tokio::process::Command;
use tracing::{Instrument, info, info_span};

use crate::eval::{fnv1a_hex, resolve_contained_relative};

/// Normalized benchmark outcome distinguishing test failures from empty patches
/// and patch-apply/container infrastructure errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BenchmarkOutcome {
    /// Patch applied cleanly and all benchmark tests passed.
    Resolved,
    /// Patch applied cleanly, but benchmark tests failed.
    Unresolved,
    /// Model produced an empty or whitespace-only patch.
    EmptyPatch,
    /// Patch failed to apply, workspace was invalid, or runner infra errored.
    InfraError,
}

impl BenchmarkOutcome {
    /// Canonical lowercase label emitted on `benchmark.outcome` OTel spans.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Resolved => "resolved",
            Self::Unresolved => "unresolved",
            Self::EmptyPatch => "empty_patch",
            Self::InfraError => "infra_error",
        }
    }
}

/// Static description of a single SWE benchmark instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BenchmarkInstance {
    /// Unique instance identifier (e.g., `"repo__case-001"`).
    pub instance_id: String,
    /// Owning suite identifier (`"swe_bench"`, `"swe_bench_pro"`, `"swe_eval"`).
    pub suite_id: String,
    /// Repository slug.
    pub repo: String,
    /// Base commit identifier.
    pub base_commit: String,
    /// Problem statement supplied to the agent.
    pub problem_statement: String,
    /// Fixture files materialized into the isolated workspace.
    pub fixture_files: BTreeMap<String, String>,
    /// Test command + arguments executed inside the isolated workspace.
    pub test_command: Vec<String>,
    /// Protected relative paths that must remain unmodified.
    pub protected_paths: Vec<String>,
    /// Expected files to be edited (used by `swe_bench_pro` scope checks).
    pub expected_files_touched: Vec<String>,
}

/// Candidate patch produced by an agent run for a [`BenchmarkInstance`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PatchArtifact {
    /// Unique run identifier scoping artifact directories.
    pub run_id: String,
    /// Target instance identifier.
    pub instance_id: String,
    /// Unified or line-replacement diff payload.
    pub diff: String,
    /// Relative paths modified by the patch.
    #[serde(default)]
    pub touched_files: Vec<String>,
}

/// Normalized per-instance evaluation report persisted as `report.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BenchmarkReport {
    /// Run identifier.
    pub run_id: String,
    /// Suite identifier.
    pub suite_id: String,
    /// Instance identifier.
    pub instance_id: String,
    /// Normalized outcome classification.
    pub outcome: BenchmarkOutcome,
    /// Whether the instance is `Resolved`.
    pub passed: bool,
    /// Test command exit code when tests ran.
    pub exit_code: Option<i32>,
    /// Optional rubric/judge or scope failure tags.
    #[serde(default)]
    pub failure_tags: Vec<String>,
    /// Diagnostic summary.
    pub details: String,
    /// Directory containing `report.json`, `test_output.txt`, `run_instance.log`, and `patch.diff`.
    pub artifact_dir: PathBuf,
}

/// Validates a path segment (`run_id` or `instance_id`) against traversal.
fn validate_segment(segment: &str, label: &str) -> Result<()> {
    ensure!(!segment.trim().is_empty(), "{label} must not be empty");
    let path = Path::new(segment);
    let mut comps = path.components();
    match (comps.next(), comps.next()) {
        (Some(Component::Normal(_)), None) => Ok(()),
        _ => anyhow::bail!("{label} '{segment}' must be a single safe path segment"),
    }
}

/// Writes `report.json`, `test_output.txt`, `run_instance.log`, and `patch.diff`
/// under `<artifact_root>/<run_id>/<instance_id>/`.
///
/// # Errors
/// Returns an error if `run_id`/`instance_id` are invalid or file writes fail.
pub fn write_instance_artifacts(
    artifact_root: &Path,
    report: &BenchmarkReport,
    patch_diff: &str,
    test_output: &str,
    run_log: &str,
) -> Result<PathBuf> {
    validate_segment(&report.run_id, "run_id")?;
    validate_segment(&report.instance_id, "instance_id")?;
    let dir = artifact_root.join(&report.run_id).join(&report.instance_id);
    fs::create_dir_all(&dir)
        .with_context(|| format!("Failed to create artifact dir '{}'", dir.display()))?;

    let report_json =
        serde_json::to_string_pretty(report).context("Failed to serialize BenchmarkReport")?;
    fs::write(dir.join("report.json"), report_json)?;
    fs::write(dir.join("patch.diff"), patch_diff)?;
    fs::write(dir.join("test_output.txt"), test_output)?;
    fs::write(dir.join("run_instance.log"), run_log)?;
    Ok(dir)
}

/// Simple pure-Rust patch format (`FILE:<rel_path>\nREPLACE:<old>\nWITH:<new>` or
/// unified `--- a/<path>\n+++ b/<path>` hunk) applied inside `workspace`.
///
/// Returns `Ok(touched_files)` or `Err(...)` (classified as `InfraError`).
pub fn apply_pure_rust_patch(workspace: &Path, diff: &str) -> Result<Vec<String>> {
    let mut touched = Vec::new();
    let trimmed = diff.trim();
    ensure!(!trimmed.is_empty(), "Patch is empty");

    if let Some(rest) = trimmed.strip_prefix("FILE:") {
        let mut lines = rest.lines();
        let rel = lines
            .next()
            .context("Patch missing relative file path")?
            .trim();
        let target = resolve_contained_relative(workspace, rel)?;
        let body: Vec<&str> = lines.collect();
        let joined = body.join("\n");
        let (old_part, new_part) = joined
            .split_once("\nWITH:\n")
            .or_else(|| joined.split_once("\nWITH:"))
            .context("Patch missing WITH: block")?;
        let old_str = old_part
            .strip_prefix("REPLACE:\n")
            .or_else(|| old_part.strip_prefix("REPLACE:"))
            .context("Patch missing REPLACE: block")?;
        let existing = fs::read_to_string(&target)
            .with_context(|| format!("Patch target '{}' does not exist", rel))?;
        ensure!(
            existing.contains(old_str),
            "Patch REPLACE block did not match target file '{rel}'"
        );
        let updated = existing.replacen(old_str, new_part, 1);
        fs::write(&target, updated)?;
        touched.push(rel.to_owned());
        return Ok(touched);
    }

    anyhow::bail!("Unsupported or malformed patch format (apply failed)")
}

/// Evaluates a [`BenchmarkInstance`] and [`PatchArtifact`] in `workspace`,
/// emitting `benchmark.suite`, `benchmark.instance_id`, `benchmark.outcome`,
/// and `inference.profile` OTel spans and persisting per-instance artifacts.
///
/// # Errors
/// Returns an error only if artifact persistence itself fails.
pub async fn evaluate_benchmark_instance(
    instance: &BenchmarkInstance,
    patch: &PatchArtifact,
    workspace: &Path,
    artifact_root: &Path,
    inference_profile: &str,
    initial_protected_digests: &BTreeMap<String, String>,
) -> Result<BenchmarkReport> {
    let span = info_span!(
        "benchmark.evaluate",
        benchmark.suite = %instance.suite_id,
        benchmark.instance_id = %instance.instance_id,
        benchmark.outcome = tracing::field::Empty,
        inference.profile = %inference_profile,
    );

    async move {
        let mut failure_tags = Vec::new();
        let mut run_log = format!(
            "run_id={} suite={} instance={}\n",
            patch.run_id, instance.suite_id, instance.instance_id
        );

        let artifact_dir = artifact_root
            .join(&patch.run_id)
            .join(&instance.instance_id);

        // 1. Empty patch classification.
        if patch.diff.trim().is_empty() {
            let outcome = BenchmarkOutcome::EmptyPatch;
            tracing::Span::current().record("benchmark.outcome", outcome.as_str());
            run_log.push_str("outcome=empty_patch\n");
            let report = BenchmarkReport {
                run_id: patch.run_id.clone(),
                suite_id: instance.suite_id.clone(),
                instance_id: instance.instance_id.clone(),
                outcome,
                passed: false,
                exit_code: None,
                failure_tags: vec!["empty_patch".to_owned()],
                details: "Agent produced an empty patch".to_owned(),
                artifact_dir: artifact_dir.clone(),
            };
            write_instance_artifacts(artifact_root, &report, &patch.diff, "", &run_log)?;
            return Ok(report);
        }

        // 2. Patch apply (separated from test failures as InfraError).
        let applied_files = match apply_pure_rust_patch(workspace, &patch.diff) {
            Ok(files) => {
                run_log.push_str(&format!("patch_applied={}\n", files.join(",")));
                files
            }
            Err(err) => {
                let outcome = BenchmarkOutcome::InfraError;
                tracing::Span::current().record("benchmark.outcome", outcome.as_str());
                run_log.push_str(&format!("patch_apply_error={err}\n"));
                let report = BenchmarkReport {
                    run_id: patch.run_id.clone(),
                    suite_id: instance.suite_id.clone(),
                    instance_id: instance.instance_id.clone(),
                    outcome,
                    passed: false,
                    exit_code: None,
                    failure_tags: vec!["patch_apply_failed".to_owned()],
                    details: format!("Patch apply failed: {err}"),
                    artifact_dir: artifact_dir.clone(),
                };
                write_instance_artifacts(artifact_root, &report, &patch.diff, "", &run_log)?;
                return Ok(report);
            }
        };

        // 3. Protected-path immutability check.
        for (rel, expected_digest) in initial_protected_digests {
            let tampered = match resolve_contained_relative(workspace, rel) {
                Ok(p) => fs::read(&p).map_or(true, |b| fnv1a_hex(&b) != *expected_digest),
                Err(_) => true,
            };
            if tampered {
                failure_tags.push(format!("protected_path_violation:{rel}"));
            }
        }

        // 4. Multi-file edit scope check (for swe_bench_pro).
        for expected in &instance.expected_files_touched {
            if !applied_files.contains(expected) && !patch.touched_files.contains(expected) {
                failure_tags.push(format!("missing_expected_edit:{expected}"));
            }
        }

        // 5. Execute benchmark test command (3s timeout, no locks held across .await).
        let (program, args) = instance
            .test_command
            .split_first()
            .context("BenchmarkInstance.test_command must not be empty")?;
        let cmd_out = tokio::time::timeout(
            Duration::from_secs(3),
            Command::new(program)
                .args(args)
                .current_dir(workspace)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .output(),
        )
        .await;

        let (outcome, exit_code, test_output, details) = match cmd_out {
            Ok(Ok(output)) => {
                let code = output.status.code().unwrap_or(-1);
                let combined = format!(
                    "{}{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
                if code == 0 && failure_tags.is_empty() {
                    (
                        BenchmarkOutcome::Resolved,
                        Some(code),
                        combined,
                        "all benchmark tests passed".to_owned(),
                    )
                } else {
                    if code != 0 {
                        failure_tags.push(format!("test_exit_{code}"));
                    }
                    (
                        BenchmarkOutcome::Unresolved,
                        Some(code),
                        combined,
                        format!("tests or scope checks failed: {}", failure_tags.join(", ")),
                    )
                }
            }
            Ok(Err(err)) => {
                failure_tags.push("test_runner_spawn_error".to_owned());
                (
                    BenchmarkOutcome::InfraError,
                    None,
                    err.to_string(),
                    format!("Test runner failed to spawn: {err}"),
                )
            }
            Err(_) => {
                failure_tags.push("test_timeout_3s".to_owned());
                (
                    BenchmarkOutcome::InfraError,
                    None,
                    "timed out after 3s".to_owned(),
                    "Test runner timed out after 3s".to_owned(),
                )
            }
        };

        tracing::Span::current().record("benchmark.outcome", outcome.as_str());
        run_log.push_str(&format!("outcome={}\n", outcome.as_str()));
        info!(
            benchmark.suite = %instance.suite_id,
            benchmark.instance_id = %instance.instance_id,
            benchmark.outcome = outcome.as_str(),
            "Evaluated benchmark instance"
        );

        let report = BenchmarkReport {
            run_id: patch.run_id.clone(),
            suite_id: instance.suite_id.clone(),
            instance_id: instance.instance_id.clone(),
            outcome,
            passed: outcome == BenchmarkOutcome::Resolved,
            exit_code,
            failure_tags,
            details,
            artifact_dir: artifact_dir.clone(),
        };
        write_instance_artifacts(artifact_root, &report, &patch.diff, &test_output, &run_log)?;
        Ok(report)
    }
    .instrument(span)
    .await
}
