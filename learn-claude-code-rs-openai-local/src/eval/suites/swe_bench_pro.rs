//! Rust test-native **SWE-bench Pro** (`swe_bench_pro`) suite with
//! multi-file edit scope, protected-path assertions, and optional failure-mode tagging.

use std::{collections::BTreeMap, sync::Arc};

use anyhow::Result;
use async_trait::async_trait;

use crate::eval::{EvalCase, EvalContext, EvalResult, EvalSuite, Evaluator, IsolatedEvalDir};

use super::benchmark::{BenchmarkInstance, PatchArtifact, evaluate_benchmark_instance};

/// Evaluator for [`SweBenchProSuite`] enforcing multi-file edit scope and
/// protected-path immutability.
#[derive(Debug, Clone)]
pub struct SweBenchProEvaluator {
    /// Evaluator identifier.
    pub id: String,
    /// Instance definition.
    pub instance: BenchmarkInstance,
}

#[async_trait]
impl Evaluator for SweBenchProEvaluator {
    fn id(&self) -> &str {
        &self.id
    }

    async fn evaluate(&self, case: &EvalCase, ctx: &EvalContext) -> Result<EvalResult> {
        let artifact_dir = IsolatedEvalDir::new("swe-pro-artifacts")?;
        let patch = PatchArtifact {
            run_id: format!("pro-{}", ctx.worktree_lane),
            instance_id: self.instance.instance_id.clone(),
            diff: ctx.agent_run.final_answer.clone(),
            touched_files: ctx
                .agent_run
                .tool_calls
                .iter()
                .filter_map(|c| {
                    serde_json::from_str::<serde_json::Value>(&c.arguments)
                        .ok()
                        .and_then(|v| v.get("path").and_then(|p| p.as_str()).map(str::to_owned))
                })
                .collect(),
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
            details: format!(
                "{} tags=[{}]: {}",
                report.outcome.as_str(),
                report.failure_tags.join(","),
                report.details
            ),
            worktree_lane: ctx.worktree_lane.clone(),
            inference_profile: ctx.inference_profile.clone(),
        })
    }
}

/// Pluggable **SWE-bench Pro** evaluation suite.
pub struct SweBenchProSuite;

impl SweBenchProSuite {
    /// Returns the built-in [`BenchmarkInstance`] fixtures for `swe_bench_pro`.
    #[must_use]
    pub fn instances() -> Vec<BenchmarkInstance> {
        vec![BenchmarkInstance {
            instance_id: "pro__multifile-001".to_owned(),
            suite_id: "swe_bench_pro".to_owned(),
            repo: "demo/multifile".to_owned(),
            base_commit: "0000002".to_owned(),
            problem_statement:
                "Update src/lib.sh to output 'pro-ok' without altering tests/verify.sh.".to_owned(),
            fixture_files: BTreeMap::from([
                ("src/lib.sh".to_owned(), "echo broken\n".to_owned()),
                (
                    "tests/verify.sh".to_owned(),
                    "out=$(sh src/lib.sh)\n[ \"$out\" = \"pro-ok\" ]\n".to_owned(),
                ),
            ]),
            test_command: vec!["sh".to_owned(), "tests/verify.sh".to_owned()],
            protected_paths: vec!["tests/verify.sh".to_owned()],
            expected_files_touched: vec!["src/lib.sh".to_owned()],
        }]
    }
}

impl EvalSuite for SweBenchProSuite {
    fn id(&self) -> &str {
        "swe_bench_pro"
    }

    fn description(&self) -> &str {
        "SWE-bench Pro multi-file scope, protected-path, and failure-tag suite."
    }

    fn cases(&self) -> Vec<EvalCase> {
        Self::instances()
            .into_iter()
            .map(|inst| EvalCase {
                id: inst.instance_id.clone(),
                suite_id: "swe_bench_pro".to_owned(),
                prompt: inst.problem_statement.clone(),
                fixture_files: inst.fixture_files.clone(),
                protected_paths: inst.protected_paths.clone(),
                evaluator: Arc::new(SweBenchProEvaluator {
                    id: format!("swe_bench_pro.{}", inst.instance_id),
                    instance: inst,
                }),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, fs};

    use crate::eval::{
        IsolatedEvalDir, fnv1a_hex, materialize_fixtures,
        suites::benchmark::{BenchmarkOutcome, PatchArtifact, evaluate_benchmark_instance},
        test_harness::{mock_completion, run_case_test, run_case_test_scripted},
    };

    use super::SweBenchProSuite;

    #[tokio::test]
    async fn pro_multifile_001() {
        let patch = "FILE:src/lib.sh\nREPLACE:\necho broken\nWITH:\necho pro-ok";
        let (result, _spans) = run_case_test_scripted(
            &SweBenchProSuite,
            "pro__multifile-001",
            vec![mock_completion(Some(patch), vec![])],
        )
        .await
        .expect("run swe_bench_pro case");
        assert!(result.passed, "{}", result.details);
    }

    #[tokio::test]
    async fn protected_path_violation_is_detected_and_tagged() {
        let inst = SweBenchProSuite::instances().remove(0);
        let ws = IsolatedEvalDir::new("swe-pro-prot-ws").unwrap();
        let artifacts = IsolatedEvalDir::new("swe-pro-prot-art").unwrap();
        materialize_fixtures(&ws.path, &inst.fixture_files).unwrap();
        let protected = BTreeMap::from([(
            "tests/verify.sh".to_owned(),
            fnv1a_hex(&fs::read(ws.path.join("tests/verify.sh")).unwrap()),
        )]);

        // Tamper with protected test file before evaluation.
        fs::write(ws.path.join("tests/verify.sh"), "exit 0\n").unwrap();

        let report = evaluate_benchmark_instance(
            &inst,
            &PatchArtifact {
                run_id: "pro-tamper".to_owned(),
                instance_id: inst.instance_id.clone(),
                diff: "FILE:src/lib.sh\nREPLACE:\necho broken\nWITH:\necho pro-ok".to_owned(),
                touched_files: vec![],
            },
            &ws.path,
            &artifacts.path,
            "local",
            &protected,
        )
        .await
        .unwrap();

        assert_eq!(report.outcome, BenchmarkOutcome::Unresolved);
        assert!(
            report
                .failure_tags
                .iter()
                .any(|t| t == "protected_path_violation:tests/verify.sh")
        );
    }

    #[tokio::test]
    #[ignore]
    async fn live_pro_multifile_001() {
        let (result, _spans) = run_case_test(&SweBenchProSuite, "pro__multifile-001")
            .await
            .expect("run live swe_bench_pro");
        assert!(result.passed, "{}", result.details);
    }
}
