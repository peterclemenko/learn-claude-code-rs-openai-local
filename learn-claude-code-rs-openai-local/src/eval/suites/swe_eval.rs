//! Adapter-ready **`swe_eval`** suite implemented behind [`EvalSuite`] + [`Evaluator`].

use std::{collections::BTreeMap, sync::Arc};

use anyhow::Result;
use async_trait::async_trait;

use crate::eval::{EvalCase, EvalContext, EvalResult, EvalSuite, Evaluator, IsolatedEvalDir};

use super::benchmark::{BenchmarkInstance, PatchArtifact, evaluate_benchmark_instance};

/// Adapter-ready evaluator for [`SweEvalSuite`].
#[derive(Debug, Clone)]
pub struct SweEvalEvaluator {
    /// Evaluator identifier.
    pub id: String,
    /// Instance definition.
    pub instance: BenchmarkInstance,
}

#[async_trait]
impl Evaluator for SweEvalEvaluator {
    fn id(&self) -> &str {
        &self.id
    }

    async fn evaluate(&self, case: &EvalCase, ctx: &EvalContext) -> Result<EvalResult> {
        let artifact_dir = IsolatedEvalDir::new("swe-eval-artifacts")?;
        let patch = PatchArtifact {
            run_id: format!("swe-eval-{}", ctx.worktree_lane),
            instance_id: self.instance.instance_id.clone(),
            diff: ctx.agent_run.final_answer.clone(),
            touched_files: Vec::new(),
        };
        let report = evaluate_benchmark_instance(
            &self.instance,
            &patch,
            &ctx.workspace,
            &artifact_dir.path,
            &ctx.inference_profile,
            &ctx.initial_protected_digests,
        )
        .await?;

        Ok(EvalResult {
            case_id: case.id.clone(),
            suite_id: case.suite_id.clone(),
            evaluator_id: self.id.clone(),
            passed: report.passed,
            score: if report.passed { 1.0 } else { 0.0 },
            details: format!("{}: {}", report.outcome.as_str(), report.details),
            worktree_lane: ctx.worktree_lane.clone(),
            inference_profile: ctx.inference_profile.clone(),
        })
    }
}

/// Pluggable adapter-ready **`swe_eval`** suite.
pub struct SweEvalSuite;

impl SweEvalSuite {
    /// Returns the built-in [`BenchmarkInstance`] fixtures for `swe_eval`.
    #[must_use]
    pub fn instances() -> Vec<BenchmarkInstance> {
        vec![BenchmarkInstance {
            instance_id: "swe_eval__adapter-001".to_owned(),
            suite_id: "swe_eval".to_owned(),
            repo: "demo/adapter".to_owned(),
            base_commit: "0000003".to_owned(),
            problem_statement: "Fix src/adapter.sh to print 'adapter-ok'.".to_owned(),
            fixture_files: BTreeMap::from([
                ("src/adapter.sh".to_owned(), "echo adapter-err\n".to_owned()),
                (
                    "tests/test_adapter.sh".to_owned(),
                    "out=$(sh src/adapter.sh)\n[ \"$out\" = \"adapter-ok\" ]\n".to_owned(),
                ),
            ]),
            test_command: vec!["sh".to_owned(), "tests/test_adapter.sh".to_owned()],
            protected_paths: vec!["tests/test_adapter.sh".to_owned()],
            expected_files_touched: vec!["src/adapter.sh".to_owned()],
        }]
    }
}

impl EvalSuite for SweEvalSuite {
    fn id(&self) -> &str {
        "swe_eval"
    }

    fn description(&self) -> &str {
        "Adapter-ready SWE-eval suite behind EvalSuite and Evaluator traits."
    }

    fn cases(&self) -> Vec<EvalCase> {
        Self::instances()
            .into_iter()
            .map(|inst| EvalCase {
                id: inst.instance_id.clone(),
                suite_id: "swe_eval".to_owned(),
                prompt: inst.problem_statement.clone(),
                fixture_files: inst.fixture_files.clone(),
                protected_paths: inst.protected_paths.clone(),
                evaluator: Arc::new(SweEvalEvaluator {
                    id: format!("swe_eval.{}", inst.instance_id),
                    instance: inst,
                }),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use crate::eval::test_harness::{mock_completion, run_case_test, run_case_test_scripted};

    use super::SweEvalSuite;

    #[tokio::test]
    async fn swe_eval_adapter_001() {
        let patch = "FILE:src/adapter.sh\nREPLACE:\necho adapter-err\nWITH:\necho adapter-ok";
        let (result, _spans) = run_case_test_scripted(
            &SweEvalSuite,
            "swe_eval__adapter-001",
            vec![mock_completion(Some(patch), vec![])],
        )
        .await
        .expect("run swe_eval case");
        assert!(result.passed, "{}", result.details);
    }

    #[tokio::test]
    #[ignore]
    async fn live_swe_eval_adapter_001() {
        let (result, _spans) = run_case_test(&SweEvalSuite, "swe_eval__adapter-001")
            .await
            .expect("run live swe_eval");
        assert!(result.passed, "{}", result.details);
    }
}
