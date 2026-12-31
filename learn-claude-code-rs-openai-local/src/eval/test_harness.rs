//! Test-native evaluation harness for running individual [`EvalCase`] items
//! directly under `cargo test eval::...`.
//!
//! Copies fixtures into an isolated temporary/`s18` workspace, invokes
//! [`Agent::run`] with `PermissionManager` re-checked per `s20` `ToolRouter` /
//! `shell_exec` call, evaluates assertions/trajectories/judges, and captures
//! OTel spans via [`InMemorySpanExporter`] without touching `stdout`/`stderr`.

use std::{
    collections::{BTreeMap, VecDeque},
    fs,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result};
use async_openai::types::chat::{CreateChatCompletionRequest, CreateChatCompletionResponse};
use async_trait::async_trait;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use serde_json::json;
use tracing_subscriber::prelude::*;

use crate::{
    agent::{Agent, ChatCompletionClient},
    context_window::ContextWindowProvider,
    inference::{InferenceConfig, ProfiledInferenceClient},
    teams::worktree::validate_lane_name,
    types::{AgentRonConfig, TelemetryConfig, TodoState},
};

use super::{
    EvalCase, EvalContext, EvalResult, EvalSuite, IsolatedEvalDir, fnv1a_hex, materialize_fixtures,
    resolve_contained_relative,
};

/// Scripted mock [`ChatCompletionClient`] for deterministic offline `eval::` tests.
pub(crate) struct ScriptedChatClient {
    responses: Mutex<VecDeque<CreateChatCompletionResponse>>,
}

impl ScriptedChatClient {
    pub(crate) fn new(responses: Vec<CreateChatCompletionResponse>) -> Self {
        Self {
            responses: Mutex::new(VecDeque::from(responses)),
        }
    }
}

#[async_trait]
impl ChatCompletionClient for ScriptedChatClient {
    async fn complete(
        &self,
        _request: CreateChatCompletionRequest,
    ) -> Result<CreateChatCompletionResponse> {
        let mut guard = self
            .responses
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .pop_front()
            .context("ScriptedChatClient exhausted all mock responses")
    }
}

struct FixedContextWindow(u64);

#[async_trait]
impl ContextWindowProvider for FixedContextWindow {
    fn provider_name(&self) -> &'static str {
        "eval-fixed"
    }

    async fn context_window_tokens(&self, _model: &str) -> Result<Option<u64>> {
        Ok(Some(self.0))
    }
}

/// Helper to build a synthetic OpenAI chat completion response for scripted eval tests.
pub(crate) fn mock_completion(
    content: Option<&str>,
    tool_calls: Vec<serde_json::Value>,
) -> CreateChatCompletionResponse {
    let finish_reason = if tool_calls.is_empty() {
        "stop"
    } else {
        "tool_calls"
    };
    serde_json::from_value(json!({
        "id": "eval-mock-completion",
        "object": "chat.completion",
        "created": 1,
        "model": "eval-mock-model",
        "choices": [{
            "index": 0,
            "message": {
                "role": "assistant",
                "content": content,
                "tool_calls": if tool_calls.is_empty() {
                    serde_json::Value::Null
                } else {
                    serde_json::Value::Array(tool_calls)
                }
            },
            "finish_reason": finish_reason
        }],
        "usage": {
            "prompt_tokens": 16,
            "completion_tokens": 8,
            "total_tokens": 24
        }
    }))
    .expect("valid mock CreateChatCompletionResponse")
}

/// Runs a single [`EvalCase`] from `suite` using scripted model responses and
/// returns `(EvalResult, Vec<SpanData>)` with an isolated workspace and
/// [`InMemorySpanExporter`].
///
/// Enforces a 3-second timeout so hung evaluations fail cleanly.
///
/// # Errors
/// Returns an error if `case_id` is missing, fixture materialization fails,
/// `Agent::run` errors, or evaluation fails.
pub(crate) async fn run_case_test_scripted(
    suite: &dyn EvalSuite,
    case_id: &str,
    responses: Vec<CreateChatCompletionResponse>,
) -> Result<(EvalResult, Vec<SpanData>)> {
    let client: Arc<dyn ChatCompletionClient> = Arc::new(ScriptedChatClient::new(responses));
    run_case_test_with_client(suite, case_id, "eval-mock", |_| client).await
}

/// Variant of [`run_case_test_scripted`] that builds scripted responses with
/// access to the isolated workspace path.
pub(crate) async fn run_case_test_scripted_with_workspace<F>(
    suite: &dyn EvalSuite,
    case_id: &str,
    build_responses: F,
) -> Result<(EvalResult, Vec<SpanData>)>
where
    F: FnOnce(&Path) -> Vec<CreateChatCompletionResponse>,
{
    run_case_test_with_client(suite, case_id, "eval-mock", move |ws| {
        Arc::new(ScriptedChatClient::new(build_responses(ws)))
    })
    .await
}

/// Runs a single [`EvalCase`] from `suite` against the live inference profile
/// configured in `config/inference.ron` (for `#[ignore]` live tests).
///
/// # Errors
/// Returns an error if loading `config/inference.ron`, running `Agent::run`, or
/// evaluating fails.
#[allow(dead_code)]
pub(crate) async fn run_case_test(
    suite: &dyn EvalSuite,
    case_id: &str,
) -> Result<(EvalResult, Vec<SpanData>)> {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .context("Package manifest directory has no workspace parent")?;
    let cfg = InferenceConfig::load(repo_root.join("config/inference.ron"))?;
    let (profile_name, profile) = cfg.active()?;
    let client: Arc<dyn ChatCompletionClient> = Arc::new(ProfiledInferenceClient::from_profile(
        profile_name,
        profile.clone(),
    )?);
    run_case_test_with_client(suite, case_id, profile_name, move |_| client).await
}

async fn run_case_test_with_client<F>(
    suite: &dyn EvalSuite,
    case_id: &str,
    inference_profile: &str,
    build_client: F,
) -> Result<(EvalResult, Vec<SpanData>)>
where
    F: FnOnce(&Path) -> Arc<dyn ChatCompletionClient>,
{
    let case: EvalCase = suite
        .cases()
        .into_iter()
        .find(|c| c.id == case_id)
        .with_context(|| format!("Case '{case_id}' not found in suite '{}'", suite.id()))?;

    let worktree_lane = format!("s21-eval-{}", case.id);
    validate_lane_name(&worktree_lane)?;

    let isolated = IsolatedEvalDir::new(&worktree_lane)?;
    let workspace = isolated.path.clone();
    materialize_fixtures(&workspace, &case.fixture_files)?;

    let mut initial_protected_digests = BTreeMap::new();
    for rel in &case.protected_paths {
        let path = resolve_contained_relative(&workspace, rel)?;
        let bytes =
            fs::read(&path).with_context(|| format!("Protected fixture path '{rel}' missing"))?;
        initial_protected_digests.insert(rel.clone(), fnv1a_hex(&bytes));
    }

    let mut agent_cfg = test_eval_agent_config();
    agent_cfg.allowed_tools = vec![
        "read_file".to_owned(),
        "write_file".to_owned(),
        "edit_file".to_owned(),
        "bash".to_owned(),
    ];

    let client = build_client(&workspace);
    let mut agent = Agent::new_with_chat_client(
        agent_cfg,
        Arc::new(Mutex::new(TodoState::default())),
        Arc::new(FixedContextWindow(8192)),
        client,
    )?;
    agent.set_eval_workspace(&worktree_lane, &workspace);

    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("s21-eval-harness")));
    let dispatch = tracing::Dispatch::new(subscriber);

    let agent_run = {
        let _guard = tracing::dispatcher::set_default(&dispatch);
        tokio::time::timeout(Duration::from_secs(3), agent.run(case.prompt.clone()))
            .await
            .context("Agent::run timed out after 3s in eval test harness")??
    };

    let ctx = EvalContext {
        workspace,
        worktree_lane,
        inference_profile: inference_profile.to_owned(),
        agent_run,
        initial_protected_digests,
    };

    let result = {
        let _guard = tracing::dispatcher::set_default(&dispatch);
        tokio::time::timeout(Duration::from_secs(3), case.evaluator.evaluate(&case, &ctx))
            .await
            .context("Evaluator::evaluate timed out after 3s in eval test harness")??
    };

    provider.force_flush().context("flush eval OTel spans")?;
    let spans = exporter
        .get_finished_spans()
        .context("collect eval OTel spans")?;
    provider.shutdown().context("shutdown eval OTel provider")?;

    Ok((result, spans))
}

fn test_eval_agent_config() -> AgentRonConfig {
    AgentRonConfig {
        name: "s21-eval-agent".to_owned(),
        base_url: "http://127.0.0.1:11434/v1".to_owned(),
        api_key: "eval-test-key".to_owned(),
        model: "eval-mock-model".to_owned(),
        system_prompt: "You are a concise coding assistant.".to_owned(),
        active_prompt: None,
        temperature: 0.1,
        allowed_tools: vec![
            "read_file".to_owned(),
            "write_file".to_owned(),
            "edit_file".to_owned(),
            "bash".to_owned(),
        ],
        max_turns: 6,
        subagents: Vec::new(),
        ollama_base_url: "http://127.0.0.1:11434".to_owned(),
        skills_dir: Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("workspace parent")
            .join("skills"),
        telemetry: TelemetryConfig::default(),
    }
}
