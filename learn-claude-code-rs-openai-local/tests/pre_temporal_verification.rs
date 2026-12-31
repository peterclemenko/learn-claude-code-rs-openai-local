//! Pre-Temporal end-to-end verification suite for `learn-claude-code-rs-openai-local`.
//!
//! Verifies that loop and multi-host graph modes run cleanly over
//! [`LocalGraphRunner`], [`MultiHostTransportAdapter`], `s20` `ShellConfig`,
//! Grafeo (`StoolapGrafeoStore`), and `ProfiledInferenceClient` while preserving
//! the pure [`ExecutionCoordinator`] seam for a future `TemporalCoordinator`.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::Result;
use async_openai::types::chat::{
    ChatCompletionRequestMessage, ChatCompletionRequestSystemMessageArgs,
    ChatCompletionRequestUserMessageArgs, CreateChatCompletionRequestArgs,
};
use async_trait::async_trait;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tracing_subscriber::prelude::*;

use learn_claude_code_rs_openai_local::{
    graph::{
        ActivityExecutor, ActivityRequest, CoordinatorAction, EdgeCondition, EdgeSpec,
        ExecutionBudget, ExecutionCoordinator, GrafeoStore, GraphEnvelope, GraphRunStatus,
        GraphSpec, GraphState, InMemoryIdempotencyLedger, LocalExecutionCoordinator,
        LocalGraphRunner, MultiHostTransportAdapter, NodeKind, NodeOutcome, NodeSpec,
        OutcomeStatus, ResolvedEndpoint, StoolapGrafeoStore, TransportBackend, TransportKind,
        TransportManifest, TransportResponse, escape_remote_payload_as_toon,
    },
    inference::{InferenceConfig, ProfiledInferenceClient},
    tools::shell_config::ShellKind,
};

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("workspace parent")
        .to_path_buf()
}

struct NoopTransportBackend;

#[async_trait]
impl TransportBackend for NoopTransportBackend {
    async fn send(
        &self,
        endpoint: &ResolvedEndpoint,
        _envelope: &GraphEnvelope,
    ) -> Result<TransportResponse> {
        Ok(TransportResponse {
            ok: true,
            retryable: false,
            payload: Some(format!("ok:{}", endpoint.target)),
            error: None,
            deduplicated: false,
        })
    }
}

#[test]
fn pure_coordinator_replay_determinism_without_io_or_clock_leakage() {
    let spec = GraphSpec {
        id: "pre-temporal-replay".to_owned(),
        entry_node: "plan".to_owned(),
        nodes: vec![
            NodeSpec {
                id: "plan".to_owned(),
                kind: NodeKind::AgentLoop,
                max_retries: Some(1),
                backoff_ms: 10,
                metadata: BTreeMap::new(),
            },
            NodeSpec {
                id: "route".to_owned(),
                kind: NodeKind::RouterNode,
                max_retries: None,
                backoff_ms: 0,
                metadata: BTreeMap::new(),
            },
            NodeSpec {
                id: "done".to_owned(),
                kind: NodeKind::Terminal,
                max_retries: None,
                backoff_ms: 0,
                metadata: BTreeMap::new(),
            },
        ],
        edges: vec![
            EdgeSpec {
                from: "plan".to_owned(),
                to: "route".to_owned(),
                condition: EdgeCondition::OnSuccess,
                label: Some("plan_to_route".to_owned()),
                metadata: BTreeMap::new(),
            },
            EdgeSpec {
                from: "route".to_owned(),
                to: "done".to_owned(),
                condition: EdgeCondition::OnRoute("ship".to_owned()),
                label: Some("route_to_done".to_owned()),
                metadata: BTreeMap::new(),
            },
        ],
        budget: ExecutionBudget::default(),
        metadata: BTreeMap::new(),
    };

    let events = vec![
        NodeOutcome {
            node_id: "plan".to_owned(),
            epoch: 1,
            idempotency_key: "replay-1:plan:1:0".to_owned(),
            status: OutcomeStatus::RetryableError {
                reason: "transient".to_owned(),
            },
            tokens_used: 10,
            wall_secs_elapsed: 1,
            output: None,
        },
        NodeOutcome {
            node_id: "plan".to_owned(),
            epoch: 2,
            idempotency_key: "replay-1:plan:2:1".to_owned(),
            status: OutcomeStatus::Success,
            tokens_used: 40,
            wall_secs_elapsed: 1,
            output: Some("planned".to_owned()),
        },
        NodeOutcome {
            node_id: "route".to_owned(),
            epoch: 3,
            idempotency_key: "replay-1:route:3:0".to_owned(),
            status: OutcomeStatus::Route {
                label: "ship".to_owned(),
            },
            tokens_used: 15,
            wall_secs_elapsed: 1,
            output: None,
        },
        NodeOutcome {
            node_id: "done".to_owned(),
            epoch: 4,
            idempotency_key: "replay-1:done:4:0".to_owned(),
            status: OutcomeStatus::Success,
            tokens_used: 5,
            wall_secs_elapsed: 1,
            output: Some("shipped".to_owned()),
        },
    ];

    let coordinator = LocalExecutionCoordinator;
    let replay = |seq: &[NodeOutcome]| -> (GraphState, Vec<CoordinatorAction>) {
        let mut state = GraphState::new(&spec, "replay-1");
        let actions = seq
            .iter()
            .cloned()
            .map(|outcome| coordinator.transition(&spec, &mut state, outcome).unwrap())
            .collect();
        (state, actions)
    };

    let (state_a, actions_a) = replay(&events);
    let (state_b, actions_b) = replay(&events);
    assert_eq!(actions_a, actions_b);
    assert_eq!(state_a, state_b);
    assert_eq!(state_a.status, GraphRunStatus::Completed);
}

#[tokio::test]
async fn multi_host_duplicate_delivery_and_stale_epoch_apply_grafeo_once() {
    let store = Arc::new(StoolapGrafeoStore::open_in_memory().expect("open Stoolap store"));
    let ledger = Arc::new(InMemoryIdempotencyLedger::new());
    let adapter = MultiHostTransportAdapter::with_permissions_dir(
        TransportManifest::default(),
        Arc::new(NoopTransportBackend),
        ledger,
        store.clone(),
        repository_root().join("config/permissions"),
        None,
    )
    .expect("create adapter");

    let spec = GraphSpec {
        id: "dup-graph".to_owned(),
        entry_node: "pub".to_owned(),
        nodes: vec![NodeSpec {
            id: "pub".to_owned(),
            kind: NodeKind::PubSubPublish,
            max_retries: None,
            backoff_ms: 0,
            metadata: BTreeMap::new(),
        }],
        edges: vec![],
        budget: ExecutionBudget::default(),
        metadata: BTreeMap::from([("lane".to_owned(), "s18-lane-a".to_owned())]),
    };
    let state = GraphState::new(&spec, "run-multi-dup");

    for (kind, target) in [
        (TransportKind::Nats, "graph.nats"),
        (TransportKind::Mqtt, "graph/mqtt"),
    ] {
        let envelope = GraphEnvelope {
            graph_id: "dup-graph".to_owned(),
            run_id: "run-multi-dup".to_owned(),
            node_id: "pub".to_owned(),
            epoch: 3,
            idempotency_key: format!("run-multi-dup:pub:3:{}", kind.as_str()),
            transport_kind: kind,
            target: target.to_owned(),
            peer_host: "peer-host-1".to_owned(),
            payload_toon: escape_remote_payload_as_toon("worker", "payload"),
            tool_name: Some("check_tasks".to_owned()),
            high_risk: false,
            caller_pre_approved: false,
        };

        let first = adapter
            .handle_inbound(envelope.clone(), &spec, &state)
            .await
            .expect("first delivery");
        assert!(!first.deduplicated);

        let dup = adapter
            .handle_inbound(envelope.clone(), &spec, &state)
            .await
            .expect("duplicate delivery");
        assert!(dup.deduplicated);

        let mut stale = envelope;
        stale.epoch = 2;
        stale.idempotency_key = format!("run-multi-dup:pub:2:{}", kind.as_str());
        assert!(adapter.handle_inbound(stale, &spec, &state).await.is_err());
    }

    assert_eq!(store.list_snapshots("run-multi-dup").unwrap().len(), 2);
}

#[tokio::test]
async fn remote_a2a_shell_exec_is_denied_under_strict_and_plan_modes_for_all_shells() {
    let permissions_dir = repository_root().join("config/permissions");
    let spec = GraphSpec {
        id: "perm-a2a".to_owned(),
        entry_node: "exec".to_owned(),
        nodes: vec![NodeSpec {
            id: "exec".to_owned(),
            kind: NodeKind::A2aDelegate,
            max_retries: None,
            backoff_ms: 0,
            metadata: BTreeMap::new(),
        }],
        edges: vec![],
        budget: ExecutionBudget::default(),
        metadata: BTreeMap::new(),
    };
    let state = GraphState::new(&spec, "run-perm-a2a");

    for profile_cmd in ["/profile strict", "/mode plan"] {
        let adapter = MultiHostTransportAdapter::with_permissions_dir(
            TransportManifest::default(),
            Arc::new(NoopTransportBackend),
            Arc::new(InMemoryIdempotencyLedger::new()),
            Arc::new(StoolapGrafeoStore::open_in_memory().unwrap()),
            &permissions_dir,
            Some(profile_cmd),
        )
        .expect("create adapter with permissions");

        for shell in [ShellKind::Bash, ShellKind::Nu, ShellKind::Posh] {
            let envelope = GraphEnvelope {
                graph_id: "perm-a2a".to_owned(),
                run_id: "run-perm-a2a".to_owned(),
                node_id: "exec".to_owned(),
                epoch: 1,
                idempotency_key: format!("run-perm-a2a:{profile_cmd}:{}", shell.as_str()),
                transport_kind: TransportKind::A2a,
                target: "/v1/tasks".to_owned(),
                peer_host: "remote-a2a".to_owned(),
                payload_toon: escape_remote_payload_as_toon(
                    "worker",
                    &format!("shell={}", shell.as_str()),
                ),
                tool_name: Some("shell_exec".to_owned()),
                high_risk: true,
                caller_pre_approved: true,
            };

            let err = adapter
                .handle_inbound(envelope, &spec, &state)
                .await
                .expect_err("executing host must deny high-risk A2a shell_exec");
            assert!(err.to_string().contains("Strict and plan profiles deny"));
        }
    }
}

struct PhoneBudgetExecutor {
    client: Arc<ProfiledInferenceClient>,
}

#[async_trait]
impl ActivityExecutor for PhoneBudgetExecutor {
    async fn execute_node(&self, request: ActivityRequest) -> Result<NodeOutcome> {
        let big_toon = format!("tool_output[1]{{body}}:\n\"{}\"", "a".repeat(36_000));
        let sys: ChatCompletionRequestMessage = ChatCompletionRequestSystemMessageArgs::default()
            .content("System identity")
            .build()?
            .into();
        let history: ChatCompletionRequestMessage = ChatCompletionRequestUserMessageArgs::default()
            .content(big_toon)
            .build()?
            .into();
        let user: ChatCompletionRequestMessage = ChatCompletionRequestUserMessageArgs::default()
            .content("Summarize")
            .build()?
            .into();
        let req = CreateChatCompletionRequestArgs::default()
            .model("permissive")
            .max_tokens(12_000u32)
            .messages(vec![sys, history, user])
            .build()?;
        let resp = self.client.complete_chat(req).await?;
        let text = resp.choices[0].message.content.clone();
        Ok(NodeOutcome {
            node_id: request.node.id,
            epoch: request.epoch,
            idempotency_key: request.idempotency_key,
            status: OutcomeStatus::Success,
            tokens_used: 32,
            wall_secs_elapsed: 1,
            output: text,
        })
    }
}

#[tokio::test]
async fn otel_phone_budget_8192_compacts_toon_and_emits_grafeo_and_inference_spans() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = vec![0u8; 65536];
        let n = stream.read(&mut buf).await.unwrap();
        let raw_req = String::from_utf8_lossy(&buf[..n]);
        let body_start = raw_req.find("\r\n\r\n").map(|i| i + 4).unwrap_or(0);
        let payload: serde_json::Value = serde_json::from_str(&raw_req[body_start..]).unwrap();
        let max_tokens = payload["max_tokens"].as_u64().unwrap();
        assert!(max_tokens <= 8192, "max_tokens {max_tokens} exceeded 8192");

        let reply = serde_json::json!({
            "id": "chatcmpl-phone",
            "object": "chat.completion",
            "created": 1,
            "model": "permissive",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "bounded-ok"},
                "finish_reason": "stop"
            }],
            "usage": {
                "prompt_tokens": 100,
                "completion_tokens": 4,
                "total_tokens": 104,
                "prompt_tokens_details": {"cached_tokens": 16}
            }
        })
        .to_string();
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
            reply.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
    });

    let cfg_raw = std::fs::read_to_string(repository_root().join("config/inference.ron")).unwrap();
    let mut cfg = InferenceConfig::parse_ron(&cfg_raw).unwrap();
    let mut phone_profile = cfg
        .profiles
        .remove("iOS_local_llm_server")
        .expect("iOS_local_llm_server profile");
    assert_eq!(phone_profile.context_window_tokens, Some(8192));
    phone_profile.base_url = format!("http://{addr}/v1");

    let client = Arc::new(
        ProfiledInferenceClient::from_profile("iOS_local_llm_server", phone_profile).unwrap(),
    );
    let store = Arc::new(StoolapGrafeoStore::open_in_memory().unwrap());
    let runner = LocalGraphRunner::new(
        Arc::new(LocalExecutionCoordinator),
        Arc::new(PhoneBudgetExecutor { client }),
        store.clone(),
    );
    let spec = GraphSpec {
        id: "phone-budget-graph".to_owned(),
        entry_node: "ask".to_owned(),
        nodes: vec![NodeSpec {
            id: "ask".to_owned(),
            kind: NodeKind::Terminal,
            max_retries: None,
            backoff_ms: 0,
            metadata: BTreeMap::new(),
        }],
        edges: vec![],
        budget: ExecutionBudget::default(),
        metadata: BTreeMap::from([("profile".to_owned(), "iOS_local_llm_server".to_owned())]),
    };

    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("pre-temporal-otel")));
    let dispatch = tracing::Dispatch::new(subscriber);

    let final_state = {
        let _guard = tracing::dispatcher::set_default(&dispatch);
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            runner.run(&spec, "run-phone-8192"),
        )
        .await
        .expect("otel_phone_budget_8192 timed out after 3s")
        .unwrap()
    };
    server.await.unwrap();
    assert_eq!(final_state.status, GraphRunStatus::Completed);
    assert_eq!(final_state.last_output.as_deref(), Some("bounded-ok"));

    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    provider.shutdown().unwrap();

    let has_span_attr = |span_name: &str, key: &str| {
        spans
            .iter()
            .any(|s| s.name == span_name && s.attributes.iter().any(|kv| kv.key.as_str() == key))
    };
    assert!(has_span_attr(
        "inference.request",
        "inference.context_window_tokens"
    ));
    assert!(has_span_attr(
        "inference.request",
        "inference.prompt_budget_tokens"
    ));
    assert!(has_span_attr(
        "inference.request",
        "inference.cached_tokens"
    ));
    assert!(has_span_attr("graph.snapshot", "grafeo.projection_status"));
    assert!(has_span_attr("graph.node", "idempotency_key"));
}
