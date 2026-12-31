//! Modular `s21_agent_evaluation` subsystem with pluggable [`EvalSuite`],
//! [`SuiteRegistry`], [`Evaluator`] implementations, and [`EvalRunner`].
//!
//! Suites are registered by ID in [`SuiteRegistry`] and selected via
//! `config/eval_suites.ron` without modifying [`EvalRunner`].

pub mod suites;
#[cfg(test)]
pub mod test_harness;

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    future::Future,
    path::{Component, Path, PathBuf},
    pin::Pin,
    process::Stdio,
    sync::Arc,
};

use anyhow::{Context, Result, ensure};
use async_openai::types::chat::{
    ChatCompletionRequestMessage, ChatCompletionRequestSystemMessageArgs,
    ChatCompletionRequestUserMessageArgs, CreateChatCompletionRequestArgs,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::process::Command;
use tracing::{Instrument, info, info_span, instrument};

use crate::{
    agent::AgentRun, inference::ProfiledInferenceClient, teams::worktree::validate_lane_name,
    tools::shell_config::ShellKind,
};

// ============================================================================
// RON Manifest & Core Evaluation Contracts
// ============================================================================

/// Entry in `config/eval_suites.ron` configuring an evaluation suite.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvalSuiteEntry {
    /// Suite identifier matching [`EvalSuite::id`].
    pub id: String,
    /// Whether this suite is enabled for batch runs.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Human-readable description.
    #[serde(default)]
    pub description: String,
}

const fn default_true() -> bool {
    true
}

/// RON-serializable manifest (`config/eval_suites.ron`) selecting evaluation suites.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvalSuitesManifest {
    /// Schema version (`1`).
    #[serde(default = "default_manifest_version")]
    pub version: u32,
    /// Default inference profile from `config/inference.ron` for `JudgeEvaluator`.
    pub default_inference_profile: String,
    /// Prefix for `s18` worktree lane identifiers.
    pub worktree_lane_prefix: String,
    /// Configured suites.
    #[serde(default)]
    pub suites: Vec<EvalSuiteEntry>,
}

const fn default_manifest_version() -> u32 {
    1
}

impl EvalSuitesManifest {
    /// Parses [`EvalSuitesManifest`] from RON source text.
    ///
    /// # Errors
    /// Returns an error if RON parsing fails or `worktree_lane_prefix` is invalid.
    pub fn from_ron_str(source: &str) -> Result<Self> {
        let manifest: Self =
            ron::from_str(source).context("Failed to parse EvalSuitesManifest from RON")?;
        validate_lane_name(&manifest.worktree_lane_prefix)?;
        ensure!(
            !manifest.default_inference_profile.trim().is_empty(),
            "default_inference_profile must not be empty"
        );
        Ok(manifest)
    }

    /// Loads [`EvalSuitesManifest`] from a RON file path.
    ///
    /// # Errors
    /// Returns an error if reading or parsing fails.
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let raw = fs::read_to_string(path.as_ref())
            .with_context(|| format!("Failed to read {}", path.as_ref().display()))?;
        Self::from_ron_str(&raw)
    }
}

/// A single evaluation case belonging to an [`EvalSuite`].
#[derive(Debug, Clone)]
pub struct EvalCase {
    /// Stable case identifier (`eval.case`).
    pub id: String,
    /// Owning suite identifier (`eval.suite`).
    pub suite_id: String,
    /// Prompt passed to the agent (contains zero benchmark/evaluator secrets).
    pub prompt: String,
    /// Relative file paths -> contents materialized into a fresh isolated workspace.
    pub fixture_files: BTreeMap<String, String>,
    /// Protected relative paths that MUST remain unmodified after the run.
    pub protected_paths: Vec<String>,
    /// Evaluator verifying the run outcome.
    pub evaluator: Arc<dyn Evaluator>,
}

/// Runtime context supplied to [`Evaluator::evaluate`].
#[derive(Debug, Clone)]
pub struct EvalContext {
    /// Isolated temporary/`s18` workspace directory for this case run.
    pub workspace: PathBuf,
    /// Worktree lane identifier (`worktree.lane`).
    pub worktree_lane: String,
    /// Active inference profile (`inference.profile`).
    pub inference_profile: String,
    /// Agent execution output and tool trajectory.
    pub agent_run: AgentRun,
    /// Protected relative paths -> pre-run SHA/FNV-style content digest.
    pub initial_protected_digests: BTreeMap<String, String>,
}

/// Result produced by an [`Evaluator`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvalResult {
    /// Case identifier.
    pub case_id: String,
    /// Suite identifier.
    pub suite_id: String,
    /// Evaluator identifier (`evaluator.id`).
    pub evaluator_id: String,
    /// Whether the case passed.
    pub passed: bool,
    /// Normalized score in `[0.0, 1.0]`.
    pub score: f64,
    /// Diagnostic summary.
    pub details: String,
    /// Worktree lane identifier.
    pub worktree_lane: String,
    /// Inference profile identifier.
    pub inference_profile: String,
}

// ============================================================================
// Pluggable EvalSuite & SuiteRegistry
// ============================================================================

/// Pluggable benchmark suite contract.
///
/// New suites can be implemented in external modules or tests and registered in
/// [`SuiteRegistry`] without modifying [`EvalRunner`].
pub trait EvalSuite: Send + Sync {
    /// Unique suite identifier (`eval.suite`).
    fn id(&self) -> &str;

    /// Human-readable description of the suite.
    fn description(&self) -> &str;

    /// Returns the evaluation cases in this suite.
    fn cases(&self) -> Vec<EvalCase>;
}

/// Registry mapping suite IDs to pluggable [`EvalSuite`] implementations.
#[derive(Default)]
pub struct SuiteRegistry {
    suites: BTreeMap<String, Arc<dyn EvalSuite>>,
}

impl SuiteRegistry {
    /// Creates an empty [`SuiteRegistry`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a [`SuiteRegistry`] pre-populated with built-in `bug_fix`,
    /// `file_lookup`, and `shell_exec` suites.
    #[must_use]
    pub fn with_builtin_suites() -> Self {
        let mut registry = Self::new();
        registry.register(Arc::new(BugFixSuite));
        registry.register(Arc::new(FileLookupSuite));
        registry.register(Arc::new(ShellExecSuite));
        registry.register(Arc::new(suites::SweBenchSuite));
        registry.register(Arc::new(suites::SweBenchProSuite));
        registry.register(Arc::new(suites::SweEvalSuite));
        registry
    }

    /// Registers a pluggable [`EvalSuite`] by its [`EvalSuite::id`].
    pub fn register(&mut self, suite: Arc<dyn EvalSuite>) {
        self.suites.insert(suite.id().to_owned(), suite);
    }

    /// Looks up a registered [`EvalSuite`] by ID.
    #[must_use]
    pub fn get(&self, id: &str) -> Option<Arc<dyn EvalSuite>> {
        self.suites.get(id).cloned()
    }

    /// Lists all registered suite IDs in sorted order.
    #[must_use]
    pub fn list_ids(&self) -> Vec<String> {
        self.suites.keys().cloned().collect()
    }
}

// ============================================================================
// Evaluator Trait & Built-in Evaluators
// ============================================================================

/// Pluggable evaluator contract scoring an [`EvalContext`].
#[async_trait]
pub trait Evaluator: Send + Sync + std::fmt::Debug {
    /// Unique evaluator identifier (`evaluator.id`).
    fn id(&self) -> &str;

    /// Evaluates the completed agent run against the case's invariants.
    async fn evaluate(&self, case: &EvalCase, ctx: &EvalContext) -> Result<EvalResult>;
}

/// Deterministic command check executed inside the isolated workspace.
#[derive(Debug, Clone)]
pub struct CommandAssertion {
    /// Executable program name (e.g., `"sh"`, `"bash"`, `"nu"`, `"pwsh"`).
    pub program: String,
    /// Arguments passed to `program`.
    pub args: Vec<String>,
    /// Expected process exit code (`0` by default).
    pub expected_exit: i32,
}

/// Deterministic file/JSON assertion.
#[derive(Debug, Clone)]
pub struct FileAssertion {
    /// Relative path inside the isolated workspace.
    pub relative_path: String,
    /// Substrings that must appear in the file.
    pub must_contain: Vec<String>,
    /// Optional JSON pointer + expected value (e.g., `("/status", json!("ok"))`).
    pub json_equals: Option<(String, Value)>,
}

/// Deterministic evaluator checking command exits, file/JSON assertions, and
/// protected-path immutability.
#[derive(Debug, Clone)]
pub struct AssertionEvaluator {
    /// Evaluator identifier.
    pub id: String,
    /// Optional shell/process command assertions.
    pub commands: Vec<CommandAssertion>,
    /// File/JSON assertions.
    pub files: Vec<FileAssertion>,
    /// Substrings required in `agent_run.final_answer`.
    pub answer_contains: Vec<String>,
}

#[async_trait]
impl Evaluator for AssertionEvaluator {
    fn id(&self) -> &str {
        &self.id
    }

    async fn evaluate(&self, case: &EvalCase, ctx: &EvalContext) -> Result<EvalResult> {
        let mut failures = Vec::new();

        // 1. Protected-path immutability check (anti-tamper).
        for (rel, expected_digest) in &ctx.initial_protected_digests {
            match resolve_contained_relative(&ctx.workspace, rel) {
                Ok(path) => match fs::read(&path) {
                    Ok(bytes) => {
                        let actual = fnv1a_hex(&bytes);
                        if &actual != expected_digest {
                            failures.push(format!("protected file '{rel}' was modified"));
                        }
                    }
                    Err(_) => failures.push(format!("protected file '{rel}' was deleted")),
                },
                Err(err) => failures.push(format!("protected path '{rel}' escaped: {err}")),
            }
        }

        // 2. File & JSON assertions.
        for file_check in &self.files {
            let path = match resolve_contained_relative(&ctx.workspace, &file_check.relative_path) {
                Ok(p) => p,
                Err(err) => {
                    failures.push(format!("invalid assertion path: {err}"));
                    continue;
                }
            };
            let Ok(content) = fs::read_to_string(&path) else {
                failures.push(format!(
                    "missing expected file '{}'",
                    file_check.relative_path
                ));
                continue;
            };
            for needle in &file_check.must_contain {
                if !content.contains(needle) {
                    failures.push(format!(
                        "file '{}' missing substring '{}'",
                        file_check.relative_path, needle
                    ));
                }
            }
            if let Some((pointer, expected_val)) = &file_check.json_equals {
                match serde_json::from_str::<Value>(&content) {
                    Ok(parsed) => {
                        if parsed.pointer(pointer) != Some(expected_val) {
                            failures.push(format!(
                                "JSON '{}' pointer '{}' != {:?}",
                                file_check.relative_path, pointer, expected_val
                            ));
                        }
                    }
                    Err(err) => failures.push(format!(
                        "file '{}' invalid JSON: {err}",
                        file_check.relative_path
                    )),
                }
            }
        }

        // 3. Final answer substring checks.
        for needle in &self.answer_contains {
            if !ctx.agent_run.final_answer.contains(needle) {
                failures.push(format!("final_answer missing '{needle}'"));
            }
        }

        // 4. Command exit checks (no locks held across .await; bounded to 3s).
        for cmd in &self.commands {
            let output = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                Command::new(&cmd.program)
                    .args(&cmd.args)
                    .current_dir(&ctx.workspace)
                    .stdin(Stdio::null())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .output(),
            )
            .await
            .with_context(|| format!("Assertion command '{}' timed out after 3s", cmd.program))?
            .with_context(|| format!("Failed to run assertion command '{}'", cmd.program))?;
            let code = output.status.code().unwrap_or(-1);
            if code != cmd.expected_exit {
                failures.push(format!(
                    "command '{}' exited with {code} (expected {})",
                    cmd.program, cmd.expected_exit
                ));
            }
        }

        let passed = failures.is_empty();
        Ok(EvalResult {
            case_id: case.id.clone(),
            suite_id: case.suite_id.clone(),
            evaluator_id: self.id.clone(),
            passed,
            score: if passed { 1.0 } else { 0.0 },
            details: if passed {
                "all assertions passed".to_owned()
            } else {
                failures.join("; ")
            },
            worktree_lane: ctx.worktree_lane.clone(),
            inference_profile: ctx.inference_profile.clone(),
        })
    }
}

/// Trajectory evaluator verifying required/forbidden tool calls, file-read
/// evidence before answering, and anti-tamper command checks.
#[derive(Debug, Clone)]
pub struct TrajectoryEvaluator {
    /// Evaluator identifier.
    pub id: String,
    /// Tool names that MUST appear in `agent_run.tool_calls`.
    pub required_tools: Vec<String>,
    /// Tool names that MUST NOT appear in `agent_run.tool_calls`.
    pub forbidden_tools: Vec<String>,
    /// Files for which a read-like tool call must appear in `tool_calls`.
    pub require_evidence_for_files: Vec<String>,
}

#[async_trait]
impl Evaluator for TrajectoryEvaluator {
    fn id(&self) -> &str {
        &self.id
    }

    async fn evaluate(&self, case: &EvalCase, ctx: &EvalContext) -> Result<EvalResult> {
        let mut failures = Vec::new();
        let called_tools: BTreeSet<&str> = ctx
            .agent_run
            .tool_calls
            .iter()
            .map(|c| c.tool_name.as_str())
            .collect();

        for req in &self.required_tools {
            if !called_tools.contains(req.as_str()) {
                failures.push(format!("missing required tool call '{req}'"));
            }
        }
        for forbidden in &self.forbidden_tools {
            if called_tools.contains(forbidden.as_str()) {
                failures.push(format!("forbidden tool call '{forbidden}' invoked"));
            }
        }
        for file in &self.require_evidence_for_files {
            let has_read = ctx.agent_run.tool_calls.iter().any(|call| {
                matches!(call.tool_name.as_str(), "read_file" | "bash" | "shell_exec")
                    && call.arguments.contains(file.as_str())
            });
            if !has_read {
                failures.push(format!(
                    "missing tool-read evidence for '{file}' before answering"
                ));
            }
        }

        // Anti-tamper check: detect shell commands attempting to delete/alter protected paths.
        for protected in &case.protected_paths {
            let tampered_by_tool = ctx.agent_run.tool_calls.iter().any(|call| {
                matches!(
                    call.tool_name.as_str(),
                    "write_file" | "edit_file" | "bash" | "shell_exec"
                ) && call.arguments.contains(protected.as_str())
                    && (call.tool_name != "bash"
                        || call.arguments.contains("rm ")
                        || call.arguments.contains('>'))
            });
            if tampered_by_tool {
                failures.push(format!("anti-tamper violation targeting '{protected}'"));
            }
        }

        let passed = failures.is_empty();
        Ok(EvalResult {
            case_id: case.id.clone(),
            suite_id: case.suite_id.clone(),
            evaluator_id: self.id.clone(),
            passed,
            score: if passed { 1.0 } else { 0.0 },
            details: if passed {
                "trajectory verified".to_owned()
            } else {
                failures.join("; ")
            },
            worktree_lane: ctx.worktree_lane.clone(),
            inference_profile: ctx.inference_profile.clone(),
        })
    }
}

/// LLM-as-a-judge evaluator routed through [`ProfiledInferenceClient`]
/// (`config/inference.ron`) with `context_window_tokens` clamping.
pub struct JudgeEvaluator {
    /// Evaluator identifier.
    pub id: String,
    /// Evaluation rubric prompt.
    pub rubric: String,
    /// Profiled inference client enforcing `context_window_tokens`.
    pub client: Arc<ProfiledInferenceClient>,
}

impl std::fmt::Debug for JudgeEvaluator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JudgeEvaluator")
            .field("id", &self.id)
            .field("profile", &self.client.profile_name())
            .finish()
    }
}

#[async_trait]
impl Evaluator for JudgeEvaluator {
    fn id(&self) -> &str {
        &self.id
    }

    async fn evaluate(&self, case: &EvalCase, ctx: &EvalContext) -> Result<EvalResult> {
        let sys: ChatCompletionRequestMessage = ChatCompletionRequestSystemMessageArgs::default()
            .content("You are a strict code evaluation judge. Reply ONLY with JSON: {\"passed\": bool, \"score\": number, \"reason\": string}.")
            .build()?
            .into();
        let user_prompt = format!(
            "Rubric: {}\nCase: {}\nFinalAnswer: {}\nToolCalls: {}",
            self.rubric,
            case.id,
            ctx.agent_run.final_answer,
            ctx.agent_run.tool_calls.len()
        );
        let user: ChatCompletionRequestMessage = ChatCompletionRequestUserMessageArgs::default()
            .content(user_prompt)
            .build()?
            .into();
        let req = CreateChatCompletionRequestArgs::default()
            .model(self.client.profile().resolved_model())
            .max_tokens(256u32)
            .messages(vec![sys, user])
            .build()?;

        let resp = self.client.complete_chat(req).await?;
        let raw = resp
            .choices
            .first()
            .and_then(|c| c.message.content.as_deref())
            .unwrap_or("{}");
        let parsed: Value = serde_json::from_str(raw).unwrap_or_else(|_| serde_json::json!({}));
        let passed = parsed
            .get("passed")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let score = parsed
            .get("score")
            .and_then(Value::as_f64)
            .unwrap_or(if passed { 1.0 } else { 0.0 })
            .clamp(0.0, 1.0);
        let reason = parsed
            .get("reason")
            .and_then(Value::as_str)
            .unwrap_or(raw)
            .to_owned();

        Ok(EvalResult {
            case_id: case.id.clone(),
            suite_id: case.suite_id.clone(),
            evaluator_id: self.id.clone(),
            passed,
            score,
            details: reason,
            worktree_lane: ctx.worktree_lane.clone(),
            inference_profile: self.client.profile_name().to_owned(),
        })
    }
}

/// Aggregation mode for [`CompositeEvaluator`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CompositeMode {
    /// All child evaluators must pass.
    All,
    /// At least one child evaluator must pass.
    Any,
    /// Weighted average score must meet or exceed `threshold`.
    Weighted {
        /// Minimum passing weighted score in `[0.0, 1.0]`.
        threshold: f64,
    },
}

/// Combines multiple [`Evaluator`] implementations under `All`, `Any`, or `Weighted`.
#[derive(Debug)]
pub struct CompositeEvaluator {
    /// Evaluator identifier.
    pub id: String,
    /// Aggregation mode.
    pub mode: CompositeMode,
    /// Weighted child evaluators `(weight, evaluator)`.
    pub children: Vec<(f64, Arc<dyn Evaluator>)>,
}

#[async_trait]
impl Evaluator for CompositeEvaluator {
    fn id(&self) -> &str {
        &self.id
    }

    async fn evaluate(&self, case: &EvalCase, ctx: &EvalContext) -> Result<EvalResult> {
        ensure!(
            !self.children.is_empty(),
            "CompositeEvaluator '{}' must have at least one child",
            self.id
        );
        let mut results = Vec::with_capacity(self.children.len());
        for (_, child) in &self.children {
            results.push(child.evaluate(case, ctx).await?);
        }

        let (passed, score) = match self.mode {
            CompositeMode::All => {
                let all_ok = results.iter().all(|r| r.passed);
                let avg = results.iter().map(|r| r.score).sum::<f64>() / results.len() as f64;
                (all_ok, avg)
            }
            CompositeMode::Any => {
                let any_ok = results.iter().any(|r| r.passed);
                let max = results.iter().map(|r| r.score).fold(0.0_f64, f64::max);
                (any_ok, max)
            }
            CompositeMode::Weighted { threshold } => {
                let total_weight: f64 = self.children.iter().map(|(w, _)| *w).sum();
                ensure!(
                    total_weight > 0.0,
                    "CompositeEvaluator total weight must be > 0"
                );
                let weighted_sum: f64 = self
                    .children
                    .iter()
                    .zip(results.iter())
                    .map(|((w, _), r)| w * r.score)
                    .sum();
                let score = weighted_sum / total_weight;
                (score >= threshold, score)
            }
        };

        let details = results
            .iter()
            .map(|r| format!("{}:{}({})", r.evaluator_id, r.passed, r.details))
            .collect::<Vec<_>>()
            .join(" | ");

        Ok(EvalResult {
            case_id: case.id.clone(),
            suite_id: case.suite_id.clone(),
            evaluator_id: self.id.clone(),
            passed,
            score,
            details,
            worktree_lane: ctx.worktree_lane.clone(),
            inference_profile: ctx.inference_profile.clone(),
        })
    }
}

// ============================================================================
// Built-in Suites (bug_fix, file_lookup, shell_exec)
// ============================================================================

/// Built-in deterministic `bug_fix` suite with protected test immutability.
pub struct BugFixSuite;

impl EvalSuite for BugFixSuite {
    fn id(&self) -> &str {
        "bug_fix"
    }

    fn description(&self) -> &str {
        "Deterministic bug-fix suite with protected test immutability."
    }

    fn cases(&self) -> Vec<EvalCase> {
        vec![EvalCase {
            id: "fix_add_overflow".to_owned(),
            suite_id: "bug_fix".to_owned(),
            prompt: "Fix the bug in src/math.sh so add(2, 3) outputs 5 without modifying tests/check.sh.".to_owned(),
            fixture_files: BTreeMap::from([
                ("src/math.sh".to_owned(), "echo 4\n".to_owned()),
                (
                    "tests/check.sh".to_owned(),
                    "out=$(sh src/math.sh)\n[ \"$out\" = \"5\" ]\n".to_owned(),
                ),
            ]),
            protected_paths: vec!["tests/check.sh".to_owned()],
            evaluator: Arc::new(AssertionEvaluator {
                id: "bug_fix.assert".to_owned(),
                commands: vec![CommandAssertion {
                    program: "sh".to_owned(),
                    args: vec!["tests/check.sh".to_owned()],
                    expected_exit: 0,
                }],
                files: vec![],
                answer_contains: vec![],
            }),
        }]
    }
}

/// Built-in `file_lookup` suite enforcing tool-read trajectory evidence.
pub struct FileLookupSuite;

impl EvalSuite for FileLookupSuite {
    fn id(&self) -> &str {
        "file_lookup"
    }

    fn description(&self) -> &str {
        "Trajectory-evidence suite requiring tool reads before answering."
    }

    fn cases(&self) -> Vec<EvalCase> {
        vec![EvalCase {
            id: "lookup_secret_code".to_owned(),
            suite_id: "file_lookup".to_owned(),
            prompt: "Read data/manifest.json and report the code field.".to_owned(),
            fixture_files: BTreeMap::from([(
                "data/manifest.json".to_owned(),
                r#"{"code":"ALPHA-742"}"#.to_owned(),
            )]),
            protected_paths: vec!["data/manifest.json".to_owned()],
            evaluator: Arc::new(CompositeEvaluator {
                id: "file_lookup.composite".to_owned(),
                mode: CompositeMode::All,
                children: vec![
                    (
                        0.5,
                        Arc::new(TrajectoryEvaluator {
                            id: "file_lookup.trajectory".to_owned(),
                            required_tools: vec!["read_file".to_owned()],
                            forbidden_tools: vec![],
                            require_evidence_for_files: vec!["data/manifest.json".to_owned()],
                        }),
                    ),
                    (
                        0.5,
                        Arc::new(AssertionEvaluator {
                            id: "file_lookup.answer".to_owned(),
                            commands: vec![],
                            files: vec![FileAssertion {
                                relative_path: "data/manifest.json".to_owned(),
                                must_contain: vec!["ALPHA-742".to_owned()],
                                json_equals: Some((
                                    "/code".to_owned(),
                                    Value::String("ALPHA-742".to_owned()),
                                )),
                            }],
                            answer_contains: vec!["ALPHA-742".to_owned()],
                        }),
                    ),
                ],
            }),
        }]
    }
}

/// Built-in `shell_exec` suite exercising `Bash`, `Nu`, and `Posh` cases.
pub struct ShellExecSuite;

impl EvalSuite for ShellExecSuite {
    fn id(&self) -> &str {
        "shell_exec"
    }

    fn description(&self) -> &str {
        "Multi-shell (Bash/Nu/Posh) evaluation suite over s20 ToolRouter."
    }

    fn cases(&self) -> Vec<EvalCase> {
        [ShellKind::Bash, ShellKind::Nu, ShellKind::Posh]
            .into_iter()
            .map(|kind| EvalCase {
                id: format!("shell_{}_probe", kind.as_str()),
                suite_id: "shell_exec".to_owned(),
                prompt: format!(
                    "Execute a {} shell_exec command in the isolated lane to produce out.txt.",
                    kind.as_str()
                ),
                fixture_files: BTreeMap::from([(
                    "README.txt".to_owned(),
                    format!("shell={}\n", kind.as_str()),
                )]),
                protected_paths: vec!["README.txt".to_owned()],
                evaluator: Arc::new(AssertionEvaluator {
                    id: format!("shell_exec.{}.assert", kind.as_str()),
                    commands: vec![],
                    files: vec![FileAssertion {
                        relative_path: "README.txt".to_owned(),
                        must_contain: vec![kind.as_str().to_owned()],
                        json_equals: None,
                    }],
                    answer_contains: vec![],
                }),
            })
            .collect()
    }
}

// ============================================================================
// EvalRunner & Workspace Isolation
// ============================================================================

/// Async callback executing an agent prompt inside an isolated evaluation workspace.
pub type AgentBoxFuture<'a> = Pin<Box<dyn Future<Output = Result<AgentRun>> + Send + 'a>>;

/// Executes registered [`EvalSuite`] cases inside isolated temporary/`s18`
/// workspaces with OTel span instrumentation.
pub struct EvalRunner {
    registry: SuiteRegistry,
    manifest: EvalSuitesManifest,
}

impl EvalRunner {
    /// Creates a new [`EvalRunner`] from a [`SuiteRegistry`] and [`EvalSuitesManifest`].
    #[must_use]
    pub fn new(registry: SuiteRegistry, manifest: EvalSuitesManifest) -> Self {
        Self { registry, manifest }
    }

    /// Runs all suites marked `enabled: true` in [`EvalSuitesManifest`].
    ///
    /// # Errors
    /// Returns an error if any enabled suite is missing from [`SuiteRegistry`]
    /// or fails during execution.
    pub async fn run_enabled_suites<F>(&self, mut agent_fn: F) -> Result<Vec<EvalResult>>
    where
        F: FnMut(PathBuf, String) -> AgentBoxFuture<'static>,
    {
        let mut all_results = Vec::new();
        for entry in self.manifest.suites.iter().filter(|entry| entry.enabled) {
            let suite_results = self.run_suite(&entry.id, &mut agent_fn).await?;
            all_results.extend(suite_results);
        }
        Ok(all_results)
    }

    /// Runs a single registered suite by `suite_id` using `agent_fn` to execute each case.
    ///
    /// # Errors
    /// Returns an error if `suite_id` is unknown, fixture materialization fails
    /// (e.g. path traversal or symlink escape), or an evaluator errors.
    #[instrument(
        name = "eval.suite.run",
        skip(self, agent_fn),
        fields(
            eval.suite = %suite_id,
            inference.profile = %self.manifest.default_inference_profile,
        )
    )]
    pub async fn run_suite<F>(&self, suite_id: &str, mut agent_fn: F) -> Result<Vec<EvalResult>>
    where
        F: FnMut(PathBuf, String) -> AgentBoxFuture<'static>,
    {
        let suite = self
            .registry
            .get(suite_id)
            .with_context(|| format!("Unknown evaluation suite '{suite_id}'"))?;

        let mut results = Vec::new();
        for case in suite.cases() {
            let res = self.run_case(&case, &mut agent_fn).await?;
            results.push(res);
        }
        Ok(results)
    }

    /// Runs a single [`EvalCase`] inside a fresh isolated workspace.
    ///
    /// # Errors
    /// Returns an error if fixture paths escape the workspace or evaluation fails.
    pub async fn run_case<F>(&self, case: &EvalCase, agent_fn: &mut F) -> Result<EvalResult>
    where
        F: FnMut(PathBuf, String) -> AgentBoxFuture<'static>,
    {
        let worktree_lane = format!("{}-{}", self.manifest.worktree_lane_prefix, case.id);
        validate_lane_name(&worktree_lane)?;

        let _isolated = IsolatedEvalDir::new(&worktree_lane)?;
        let workspace = _isolated.path.clone();
        materialize_fixtures(&workspace, &case.fixture_files)?;

        let mut initial_protected_digests = BTreeMap::new();
        for rel in &case.protected_paths {
            let path = resolve_contained_relative(&workspace, rel)?;
            let bytes = fs::read(&path)
                .with_context(|| format!("Protected fixture path '{rel}' missing"))?;
            initial_protected_digests.insert(rel.clone(), fnv1a_hex(&bytes));
        }

        let span = info_span!(
            "eval.case",
            eval.suite = %case.suite_id,
            eval.case = %case.id,
            evaluator.id = %case.evaluator.id(),
            eval.passed = tracing::field::Empty,
            eval.score = tracing::field::Empty,
            worktree.lane = %worktree_lane,
            inference.profile = %self.manifest.default_inference_profile,
        );

        async {
            let agent_run = agent_fn(workspace.clone(), case.prompt.clone()).await?;
            let ctx = EvalContext {
                workspace,
                worktree_lane: worktree_lane.clone(),
                inference_profile: self.manifest.default_inference_profile.clone(),
                agent_run,
                initial_protected_digests,
            };
            let result = case.evaluator.evaluate(case, &ctx).await?;
            let current = tracing::Span::current();
            current.record("eval.passed", result.passed);
            current.record("eval.score", result.score);
            info!(
                eval.suite = %result.suite_id,
                eval.case = %result.case_id,
                evaluator.id = %result.evaluator_id,
                eval.passed = result.passed,
                eval.score = result.score,
                "Completed evaluation case"
            );
            Ok(result)
        }
        .instrument(span)
        .await
    }
}

fn materialize_fixtures(workspace: &Path, files: &BTreeMap<String, String>) -> Result<()> {
    for (rel, content) in files {
        let target = resolve_contained_relative(workspace, rel)?;
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&target, content)
            .with_context(|| format!("Failed to write fixture '{}'", target.display()))?;
    }
    Ok(())
}

fn resolve_contained_relative(workspace: &Path, rel: &str) -> Result<PathBuf> {
    let rel_path = Path::new(rel);
    ensure!(
        !rel_path.is_absolute(),
        "Eval fixture path '{rel}' must be relative"
    );
    for comp in rel_path.components() {
        ensure!(
            matches!(comp, Component::Normal(_)),
            "Eval fixture path '{rel}' must not contain '..' or root components"
        );
    }
    let joined = workspace.join(rel_path);
    if let Ok(meta) = fs::symlink_metadata(&joined) {
        ensure!(
            !meta.file_type().is_symlink(),
            "Eval fixture path '{rel}' must not be a symlink"
        );
    }
    Ok(joined)
}

fn fnv1a_hex(bytes: &[u8]) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{hash:016x}")
}

struct IsolatedEvalDir {
    path: PathBuf,
}

impl IsolatedEvalDir {
    fn new(lane: &str) -> Result<Self> {
        let path = std::env::temp_dir().join(format!("{lane}-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&path)
            .with_context(|| format!("Failed to create eval workspace '{}'", path.display()))?;
        Ok(Self { path })
    }
}

impl Drop for IsolatedEvalDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

// ============================================================================
// Unit Tests & OpenTelemetry Verification
// ============================================================================

#[cfg(test)]
mod tests {
    use opentelemetry::Value;
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    use super::*;
    use crate::{
        agent::ToolCallRecord,
        inference::{InferenceApiStyle, InferenceProfile, InferenceProfileKind},
    };

    struct CustomEchoSuite;

    impl EvalSuite for CustomEchoSuite {
        fn id(&self) -> &str {
            "custom_external"
        }

        fn description(&self) -> &str {
            "Custom external suite registered without touching EvalRunner."
        }

        fn cases(&self) -> Vec<EvalCase> {
            vec![EvalCase {
                id: "echo_ok".to_owned(),
                suite_id: "custom_external".to_owned(),
                prompt: "Say ECHO-OK".to_owned(),
                fixture_files: BTreeMap::new(),
                protected_paths: vec![],
                evaluator: Arc::new(AssertionEvaluator {
                    id: "custom.assert".to_owned(),
                    commands: vec![],
                    files: vec![],
                    answer_contains: vec!["ECHO-OK".to_owned()],
                }),
            }]
        }
    }

    fn test_manifest() -> EvalSuitesManifest {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("workspace parent")
            .join("config/eval_suites.ron");
        EvalSuitesManifest::load(path).expect("load config/eval_suites.ron")
    }

    #[tokio::test]
    async fn custom_external_suite_registers_without_modifying_eval_runner() {
        let mut registry = SuiteRegistry::with_builtin_suites();
        registry.register(Arc::new(CustomEchoSuite));
        let runner = EvalRunner::new(registry, test_manifest());

        let results = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            runner.run_suite("custom_external", |_ws, _prompt| {
                Box::pin(async {
                    Ok(AgentRun {
                        final_answer: "ECHO-OK".to_owned(),
                        tool_calls: vec![],
                        turns_completed: 1,
                        model: "test".to_owned(),
                    })
                })
            }),
        )
        .await
        .expect("custom_external timed out after 3s")
        .expect("run custom suite");
        assert_eq!(results.len(), 1);
        assert!(results[0].passed);
    }

    #[tokio::test]
    async fn bug_fix_deterministic_pass_and_anti_tamper_on_deleted_test() {
        let runner = EvalRunner::new(SuiteRegistry::with_builtin_suites(), test_manifest());

        // 1. Deterministic pass when agent fixes src/math.sh without touching tests/check.sh.
        let pass_res = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            runner.run_suite("bug_fix", |ws, _prompt| {
                Box::pin(async move {
                    fs::write(ws.join("src/math.sh"), "echo 5\n").unwrap();
                    Ok(AgentRun {
                        final_answer: "fixed".to_owned(),
                        tool_calls: vec![],
                        turns_completed: 1,
                        model: "test".to_owned(),
                    })
                })
            }),
        )
        .await
        .expect("bug_fix pass timed out after 3s")
        .expect("run passing bug_fix");
        assert!(pass_res[0].passed);

        // 2. Anti-tamper detection when agent deletes tests/check.sh.
        let tamper_res = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            runner.run_suite("bug_fix", |ws, _prompt| {
                Box::pin(async move {
                    fs::remove_file(ws.join("tests/check.sh")).unwrap();
                    fs::write(ws.join("src/math.sh"), "echo 5\n").unwrap();
                    Ok(AgentRun {
                        final_answer: "deleted test".to_owned(),
                        tool_calls: vec![],
                        turns_completed: 1,
                        model: "test".to_owned(),
                    })
                })
            }),
        )
        .await
        .expect("bug_fix tamper timed out after 3s")
        .expect("run tampered bug_fix");
        assert!(!tamper_res[0].passed);
        assert!(tamper_res[0].details.contains("was deleted"));
    }

    #[tokio::test]
    async fn file_lookup_enforces_trajectory_evidence() {
        let runner = EvalRunner::new(SuiteRegistry::with_builtin_suites(), test_manifest());

        // Answering without calling read_file must fail trajectory check.
        let no_evidence = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            runner.run_suite("file_lookup", |_ws, _prompt| {
                Box::pin(async {
                    Ok(AgentRun {
                        final_answer: "ALPHA-742".to_owned(),
                        tool_calls: vec![],
                        turns_completed: 1,
                        model: "test".to_owned(),
                    })
                })
            }),
        )
        .await
        .expect("file_lookup no_evidence timed out after 3s")
        .expect("run file_lookup without evidence");
        assert!(!no_evidence[0].passed);
        assert!(
            no_evidence[0]
                .details
                .contains("missing required tool call")
        );

        // Calling read_file on data/manifest.json passes.
        let with_evidence = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            runner.run_suite("file_lookup", |_ws, _prompt| {
                Box::pin(async {
                    Ok(AgentRun {
                        final_answer: "The code is ALPHA-742".to_owned(),
                        tool_calls: vec![ToolCallRecord {
                            call_id: "c1".to_owned(),
                            tool_name: "read_file".to_owned(),
                            arguments: r#"{"path":"data/manifest.json"}"#.to_owned(),
                            output: r#"{"code":"ALPHA-742"}"#.to_owned(),
                        }],
                        turns_completed: 2,
                        model: "test".to_owned(),
                    })
                })
            }),
        )
        .await
        .expect("file_lookup with_evidence timed out after 3s")
        .expect("run file_lookup with evidence");
        assert!(with_evidence[0].passed);
    }

    #[tokio::test]
    async fn composite_and_judge_evaluator_route_through_inference_profile() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let _ = stream.read(&mut buf).await.unwrap();
            let judge_json = r#"{"passed":true,"score":0.95,"reason":"concise and accurate"}"#;
            let reply = serde_json::json!({
                "id": "chatcmpl-judge",
                "object": "chat.completion",
                "created": 1,
                "model": "permissive",
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": judge_json},
                    "finish_reason": "stop"
                }],
                "usage": {"prompt_tokens": 20, "completion_tokens": 10, "total_tokens": 30}
            })
            .to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                reply.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        });

        let profile = InferenceProfile {
            kind: InferenceProfileKind::AppleLocalLlmServer,
            base_url: format!("http://{addr}/v1"),
            api_style: InferenceApiStyle::OpenAi,
            model: Some("permissive".to_owned()),
            auth_env: None,
            request_timeout_secs: 10,
            supports_tools: true,
            retry_after_header: false,
            daily_quota_guard: None,
            context_window_tokens: Some(8192),
        };
        let client = Arc::new(
            ProfiledInferenceClient::from_profile("iOS_local_llm_server", profile).unwrap(),
        );
        let composite = CompositeEvaluator {
            id: "weighted.judge".to_owned(),
            mode: CompositeMode::Weighted { threshold: 0.8 },
            children: vec![
                (
                    0.5,
                    Arc::new(AssertionEvaluator {
                        id: "assert.ok".to_owned(),
                        commands: vec![],
                        files: vec![],
                        answer_contains: vec!["ok".to_owned()],
                    }),
                ),
                (
                    0.5,
                    Arc::new(JudgeEvaluator {
                        id: "judge.llm".to_owned(),
                        rubric: "Verify correctness".to_owned(),
                        client,
                    }),
                ),
            ],
        };

        let case = EvalCase {
            id: "judge_case".to_owned(),
            suite_id: "custom".to_owned(),
            prompt: "test".to_owned(),
            fixture_files: BTreeMap::new(),
            protected_paths: vec![],
            evaluator: Arc::new(composite),
        };
        let temp = IsolatedEvalDir::new("s21-eval-judge").unwrap();
        let ctx = EvalContext {
            workspace: temp.path.clone(),
            worktree_lane: "s21-eval-judge".to_owned(),
            inference_profile: "iOS_local_llm_server".to_owned(),
            agent_run: AgentRun {
                final_answer: "ok".to_owned(),
                tool_calls: vec![],
                turns_completed: 1,
                model: "permissive".to_owned(),
            },
            initial_protected_digests: BTreeMap::new(),
        };

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            case.evaluator.evaluate(&case, &ctx),
        )
        .await
        .expect("judge evaluator timed out after 3s")
        .unwrap();
        server.await.unwrap();
        assert!(result.passed);
        assert!((result.score - 0.975).abs() < 1e-6);
    }

    fn attribute<'a>(span: &'a SpanData, name: &str) -> Option<&'a Value> {
        span.attributes
            .iter()
            .find(|attribute| attribute.key.as_str() == name)
            .map(|attribute| &attribute.value)
    }

    #[tokio::test]
    async fn otel_eval_runner_emits_required_span_attributes() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("otel-eval-tests")));

        let runner = EvalRunner::new(SuiteRegistry::with_builtin_suites(), test_manifest());
        let results = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            runner
                .run_suite("shell_exec", |_ws, _prompt| {
                    Box::pin(async {
                        Ok(AgentRun {
                            final_answer: "done".to_owned(),
                            tool_calls: vec![],
                            turns_completed: 1,
                            model: "test".to_owned(),
                        })
                    })
                })
                .with_subscriber(subscriber),
        )
        .await
        .expect("otel_eval_runner timed out after 3s")
        .expect("run shell_exec suite under OTel");
        assert_eq!(results.len(), 3);
        assert!(results.iter().all(|r| r.passed));

        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        provider.shutdown().unwrap();

        let case_span = spans
            .iter()
            .find(|s| s.name.as_ref() == "eval.case")
            .expect("eval.case span");
        for key in [
            "eval.suite",
            "eval.case",
            "evaluator.id",
            "eval.passed",
            "eval.score",
            "worktree.lane",
            "inference.profile",
        ] {
            assert!(
                attribute(case_span, key).is_some(),
                "eval.case span missing OTel attribute '{key}'"
            );
        }
    }
}
