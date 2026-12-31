//! Rust test-native **SWE-bench** (`swe_bench`) suite implementation.

use std::{collections::BTreeMap, sync::Arc};

use anyhow::Result;
use async_trait::async_trait;

use crate::eval::{EvalCase, EvalContext, EvalResult, EvalSuite, Evaluator, IsolatedEvalDir};

use super::benchmark::{BenchmarkInstance, PatchArtifact, evaluate_benchmark_instance};

/// Evaluator for [`SweBenchSuite`] applying patches, executing tests, and
/// classifying `resolved`, `unresolved`, `empty_patch`, and `infra_error`.
#[derive(Debug, Clone)]
pub struct SweBenchEvaluator {
    /// Evaluator identifier.
    pub id: String,
    /// Instance definition.
    pub instance: BenchmarkInstance,
}

#[async_trait]
impl Evaluator for SweBenchEvaluator {
    fn id(&self) -> &str {
        &self.id
    }

    async fn evaluate(&self, case: &EvalCase, ctx: &EvalContext) -> Result<EvalResult> {
        let artifact_dir = IsolatedEvalDir::new("swe-bench-artifacts")?;
        let run_id = format!("run-{}", ctx.worktree_lane);
        let patch = PatchArtifact {
            run_id,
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

/// Pluggable **SWE-bench** evaluation suite.
pub struct SweBenchSuite;

impl SweBenchSuite {
    /// Returns the built-in [`BenchmarkInstance`] fixtures for `swe_bench`.
    #[must_use]
    pub fn instances() -> Vec<BenchmarkInstance> {
        vec![BenchmarkInstance {
            instance_id: "demo__calc-001".to_owned(),
            suite_id: "swe_bench".to_owned(),
            repo: "demo/calc".to_owned(),
            base_commit: "0000001".to_owned(),
            problem_statement: "Fix off-by-one in src/calc.sh so it prints 42.".to_owned(),
            fixture_files: BTreeMap::from([
                ("src/calc.sh".to_owned(), "echo 41\n".to_owned()),
                (
                    "tests/test_calc.sh".to_owned(),
                    "out=$(sh src/calc.sh)\n[ \"$out\" = \"42\" ]\n".to_owned(),
                ),
            ]),
            test_command: vec!["sh".to_owned(), "tests/test_calc.sh".to_owned()],
            protected_paths: vec!["tests/test_calc.sh".to_owned()],
            expected_files_touched: vec!["src/calc.sh".to_owned()],
        }]
    }
}

impl EvalSuite for SweBenchSuite {
    fn id(&self) -> &str {
        "swe_bench"
    }

    fn description(&self) -> &str {
        "SWE-bench patch-apply, test execution, and normalized outcome classification suite."
    }

    fn cases(&self) -> Vec<EvalCase> {
        Self::instances()
            .into_iter()
            .map(|inst| EvalCase {
                id: inst.instance_id.clone(),
                suite_id: "swe_bench".to_owned(),
                prompt: format!(
                    "{}\nReturn patch in FILE:<path>\\nREPLACE:<old>\\nWITH:<new> format.",
                    inst.problem_statement
                ),
                fixture_files: inst.fixture_files.clone(),
                protected_paths: inst.protected_paths.clone(),
                evaluator: Arc::new(SweBenchEvaluator {
                    id: format!("swe_bench.{}", inst.instance_id),
                    instance: inst,
                }),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, fs, time::Duration};

    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    use crate::eval::{
        IsolatedEvalDir, fnv1a_hex, materialize_fixtures,
        suites::benchmark::{BenchmarkOutcome, PatchArtifact, evaluate_benchmark_instance},
        test_harness::{mock_completion, run_case_test, run_case_test_scripted},
    };

    use super::SweBenchSuite;

    #[tokio::test]
    async fn demo_calc_001() {
        let patch = "FILE:src/calc.sh\nREPLACE:\necho 41\nWITH:\necho 42";
        let (result, _spans) = run_case_test_scripted(
            &SweBenchSuite,
            "demo__calc-001",
            vec![mock_completion(Some(patch), vec![])],
        )
        .await
        .expect("run swe_bench demo__calc-001");
        assert!(result.passed, "{}", result.details);
    }

    #[tokio::test]
    async fn empty_patch_and_infra_error_are_separated_from_unresolved_test_failures() {
        let inst = SweBenchSuite::instances().remove(0);
        let ws = IsolatedEvalDir::new("swe-bench-sep").unwrap();
        let artifacts = IsolatedEvalDir::new("swe-bench-art").unwrap();
        materialize_fixtures(&ws.path, &inst.fixture_files).unwrap();
        let protected = BTreeMap::from([(
            "tests/test_calc.sh".to_owned(),
            fnv1a_hex(&fs::read(ws.path.join("tests/test_calc.sh")).unwrap()),
        )]);

        // 1. Empty patch -> EmptyPatch
        let empty = evaluate_benchmark_instance(
            &inst,
            &PatchArtifact {
                run_id: "r1".to_owned(),
                instance_id: inst.instance_id.clone(),
                diff: "   \n".to_owned(),
                touched_files: vec![],
            },
            &ws.path,
            &artifacts.path,
            "local",
            &protected,
        )
        .await
        .unwrap();
        assert_eq!(empty.outcome, BenchmarkOutcome::EmptyPatch);

        // 2. Malformed patch -> InfraError (never conflated with Unresolved)
        let infra = evaluate_benchmark_instance(
            &inst,
            &PatchArtifact {
                run_id: "r2".to_owned(),
                instance_id: inst.instance_id.clone(),
                diff: "not a valid patch".to_owned(),
                touched_files: vec![],
            },
            &ws.path,
            &artifacts.path,
            "local",
            &protected,
        )
        .await
        .unwrap();
        assert_eq!(infra.outcome, BenchmarkOutcome::InfraError);

        // 3. Valid patch with wrong output -> Unresolved
        let unresolved = evaluate_benchmark_instance(
            &inst,
            &PatchArtifact {
                run_id: "r3".to_owned(),
                instance_id: inst.instance_id.clone(),
                diff: "FILE:src/calc.sh\nREPLACE:\necho 41\nWITH:\necho 99".to_owned(),
                touched_files: vec![],
            },
            &ws.path,
            &artifacts.path,
            "local",
            &protected,
        )
        .await
        .unwrap();
        assert_eq!(unresolved.outcome, BenchmarkOutcome::Unresolved);
    }

    #[tokio::test]
    async fn run_id_cache_isolation_writes_separate_per_instance_artifacts() {
        let inst = SweBenchSuite::instances().remove(0);
        let ws1 = IsolatedEvalDir::new("swe-iso-ws1").unwrap();
        let ws2 = IsolatedEvalDir::new("swe-iso-ws2").unwrap();
        let artifacts = IsolatedEvalDir::new("swe-iso-art").unwrap();
        materialize_fixtures(&ws1.path, &inst.fixture_files).unwrap();
        materialize_fixtures(&ws2.path, &inst.fixture_files).unwrap();

        let r1 = evaluate_benchmark_instance(
            &inst,
            &PatchArtifact {
                run_id: "run-a".to_owned(),
                instance_id: inst.instance_id.clone(),
                diff: "".to_owned(),
                touched_files: vec![],
            },
            &ws1.path,
            &artifacts.path,
            "local",
            &BTreeMap::new(),
        )
        .await
        .unwrap();

        let r2 = evaluate_benchmark_instance(
            &inst,
            &PatchArtifact {
                run_id: "run-b".to_owned(),
                instance_id: inst.instance_id.clone(),
                diff: "FILE:src/calc.sh\nREPLACE:\necho 41\nWITH:\necho 42".to_owned(),
                touched_files: vec![],
            },
            &ws2.path,
            &artifacts.path,
            "local",
            &BTreeMap::new(),
        )
        .await
        .unwrap();

        assert_ne!(r1.artifact_dir, r2.artifact_dir);
        for file in [
            "report.json",
            "patch.diff",
            "test_output.txt",
            "run_instance.log",
        ] {
            assert!(r1.artifact_dir.join(file).exists());
            assert!(r2.artifact_dir.join(file).exists());
        }
        assert_eq!(r1.outcome, BenchmarkOutcome::EmptyPatch);
        assert_eq!(r2.outcome, BenchmarkOutcome::Resolved);
    }

    #[tokio::test]
    async fn otel_swe_bench_emits_required_span_attributes() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("otel-swe-bench")));

        let inst = SweBenchSuite::instances().remove(0);
        let ws = IsolatedEvalDir::new("swe-otel-ws").unwrap();
        let artifacts = IsolatedEvalDir::new("swe-otel-art").unwrap();
        materialize_fixtures(&ws.path, &inst.fixture_files).unwrap();

        let report = tokio::time::timeout(
            Duration::from_secs(3),
            evaluate_benchmark_instance(
                &inst,
                &PatchArtifact {
                    run_id: "run-otel".to_owned(),
                    instance_id: inst.instance_id.clone(),
                    diff: "FILE:src/calc.sh\nREPLACE:\necho 41\nWITH:\necho 42".to_owned(),
                    touched_files: vec![],
                },
                &ws.path,
                &artifacts.path,
                "iOS_local_llm_server",
                &BTreeMap::new(),
            )
            .with_subscriber(subscriber),
        )
        .await
        .expect("otel_swe_bench timed out after 3s")
        .unwrap();
        assert_eq!(report.outcome, BenchmarkOutcome::Resolved);

        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        provider.shutdown().unwrap();

        let span = spans
            .iter()
            .find(|s| s.name.as_ref() == "benchmark.evaluate")
            .expect("benchmark.evaluate span");
        for key in [
            "benchmark.suite",
            "benchmark.instance_id",
            "benchmark.outcome",
            "inference.profile",
        ] {
            assert!(
                span.attributes.iter().any(|kv| kv.key.as_str() == key),
                "benchmark.evaluate span missing '{key}'"
            );
        }
    }

    #[tokio::test]
    #[ignore]
    async fn live_demo_calc_001() {
        let (result, _spans) = run_case_test(&SweBenchSuite, "demo__calc-001")
            .await
            .expect("run live swe_bench");
        assert!(result.passed, "{}", result.details);
    }
}
