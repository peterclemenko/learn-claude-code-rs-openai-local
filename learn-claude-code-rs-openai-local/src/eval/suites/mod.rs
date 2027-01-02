//! Per-suite modules exporting [`EvalSuite`] implementations and standard
//! `#[tokio::test]` functions so `cargo test eval::suites::<name>` filters cleanly.

pub mod benchmark;
pub mod swe_bench;
pub mod swe_bench_pro;
pub mod swe_eval;

pub use benchmark::{
    BenchmarkInstance, BenchmarkOutcome, BenchmarkReport, PatchArtifact, apply_pure_rust_patch,
    evaluate_benchmark_instance, write_instance_artifacts,
};
pub use swe_bench::{SweBenchEvaluator, SweBenchSuite};
pub use swe_bench_pro::{SweBenchProEvaluator, SweBenchProSuite};
pub use swe_eval::{SweEvalEvaluator, SweEvalSuite};

/// Deterministic `bug_fix` suite tests.
pub mod bug_fix {
    #[cfg(test)]
    mod tests {
        use serde_json::json;

        use crate::eval::{
            BugFixSuite,
            test_harness::{mock_completion, run_case_test, run_case_test_scripted_with_workspace},
        };

        #[cfg(feature = "process-tools")]
        #[tokio::test]
        async fn fix_add_overflow() {
            let (result, spans) =
                run_case_test_scripted_with_workspace(&BugFixSuite, "fix_add_overflow", |ws| {
                    let cmd = format!("printf 'echo 5\\n' > {}/src/math.sh", ws.display());
                    vec![
                        mock_completion(
                            None,
                            vec![json!({
                                "id": "call-fix-1",
                                "type": "function",
                                "function": {
                                    "name": "bash",
                                    "arguments": json!({"command": cmd}).to_string()
                                }
                            })],
                        ),
                        mock_completion(Some("Fixed src/math.sh to output 5."), vec![]),
                    ]
                })
                .await
                .expect("run bug_fix case");
            assert!(result.passed, "expected pass, got: {}", result.details);
            assert!(spans.iter().any(|s| s.name.as_ref() == "agent.run"));
        }

        #[tokio::test]
        #[ignore]
        async fn live_fix_add_overflow() {
            let (result, _spans) = run_case_test(&BugFixSuite, "fix_add_overflow")
                .await
                .expect("run live bug_fix case");
            assert!(result.passed, "expected pass, got: {}", result.details);
        }
    }
}

/// Trajectory-evidence `file_lookup` suite tests.
pub mod file_lookup {
    #[cfg(test)]
    mod tests {
        use serde_json::json;

        use crate::eval::{
            FileLookupSuite,
            test_harness::{mock_completion, run_case_test, run_case_test_scripted},
        };

        #[tokio::test]
        async fn lookup_secret_code() {
            let responses = vec![
                mock_completion(
                    None,
                    vec![json!({
                        "id": "call-read-1",
                        "type": "function",
                        "function": {
                            "name": "read_file",
                            "arguments": r#"{"path":"data/manifest.json"}"#
                        }
                    })],
                ),
                mock_completion(Some("The code is ALPHA-742."), vec![]),
            ];
            let (result, _spans) =
                run_case_test_scripted(&FileLookupSuite, "lookup_secret_code", responses)
                    .await
                    .expect("run file_lookup case");
            assert!(result.passed, "expected pass, got: {}", result.details);
        }

        #[tokio::test]
        #[ignore]
        async fn live_lookup_secret_code() {
            let (result, _spans) = run_case_test(&FileLookupSuite, "lookup_secret_code")
                .await
                .expect("run live file_lookup case");
            assert!(result.passed, "expected pass, got: {}", result.details);
        }
    }
}

/// Multi-shell `shell_exec` (`Bash`, `Nu`, `Posh`) suite tests.
pub mod shell_exec {
    #[cfg(test)]
    mod tests {
        use crate::eval::{
            ShellExecSuite,
            test_harness::{mock_completion, run_case_test_scripted},
        };

        #[tokio::test]
        async fn shell_bash_probe() {
            let responses = vec![mock_completion(Some("bash probe ok"), vec![])];
            let (result, _spans) =
                run_case_test_scripted(&ShellExecSuite, "shell_bash_probe", responses)
                    .await
                    .expect("run shell_bash_probe");
            assert!(result.passed, "{}", result.details);
        }

        #[tokio::test]
        async fn shell_nu_probe() {
            let responses = vec![mock_completion(Some("nu probe ok"), vec![])];
            let (result, _spans) =
                run_case_test_scripted(&ShellExecSuite, "shell_nu_probe", responses)
                    .await
                    .expect("run shell_nu_probe");
            assert!(result.passed, "{}", result.details);
        }

        #[tokio::test]
        async fn shell_posh_probe() {
            let responses = vec![mock_completion(Some("posh probe ok"), vec![])];
            let (result, _spans) =
                run_case_test_scripted(&ShellExecSuite, "shell_posh_probe", responses)
                    .await
                    .expect("run shell_posh_probe");
            assert!(result.passed, "{}", result.details);
        }
    }
}
