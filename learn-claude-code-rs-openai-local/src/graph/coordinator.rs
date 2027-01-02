//! Core contracts and pure-Rust local runner for pluggable graph orchestration.
//!
//! # Architecture
//! - **Pure Transition Logic ([`ExecutionCoordinator`])**: Takes `(GraphState, NodeOutcome)`
//!   and deterministically computes [`CoordinatorAction`] without performing any I/O,
//!   acquiring locks, or sleeping.
//! - **Side-Effect Isolation ([`ActivityExecutor`])**: Wraps all external I/O
//!   (inference HTTP calls, `shell_exec`, remote NATS/MQTT/A2A/MCP calls) behind an
//!   async trait so a future `TemporalCoordinator` can reuse the exact same activity
//!   implementations.
//! - **Snapshot Persistence ([`GrafeoStore`])**: Persists [`GrafeoSnapshot`] records
//!   containing RON-serialized [`GraphState`], node metadata, and edge metadata.
//!   All store locks are acquired and released synchronously before any `.await` or
//!   [`HookDispatcher`] callback.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use chrono::{SecondsFormat, Utc};
use ron::ser::{PrettyConfig, to_string_pretty};
use serde::{Deserialize, Serialize};
#[cfg(feature = "memory-stoolap")]
use stoolap::Database;
use tokio::task::JoinSet;
use tracing::{Instrument, info, info_span, instrument};

use crate::hooks::{HookContext, HookDecision, HookDispatcher, HookEvent};

// ============================================================================
// RON-Serializable Graph Specification Types
// ============================================================================

/// Kind of node executed within a [`GraphSpec`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum NodeKind {
    /// Iterative LLM/tool agent loop turn.
    AgentLoop,
    /// Sandboxed shell execution (`shell_exec`).
    ShellNode,
    /// Conditional routing node emitting a route label.
    RouterNode,
    /// Parallel fan-out node spawning concurrent branch nodes.
    FanOut,
    /// Barrier join node aggregating fan-out branch outcomes.
    Join,
    /// Human-in-the-loop or policy approval gate.
    Gate,
    /// Remote Agent-to-Agent delegation.
    A2aDelegate,
    /// PubSub message publication (NATS/MQTT).
    PubSubPublish,
    /// Terminal sink node completing a graph run.
    Terminal,
}

impl NodeKind {
    /// Returns the canonical string identifier used in telemetry and RON metadata.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AgentLoop => "AgentLoop",
            Self::ShellNode => "ShellNode",
            Self::RouterNode => "RouterNode",
            Self::FanOut => "FanOut",
            Self::Join => "Join",
            Self::Gate => "Gate",
            Self::A2aDelegate => "A2aDelegate",
            Self::PubSubPublish => "PubSubPublish",
            Self::Terminal => "Terminal",
        }
    }
}

impl fmt::Display for NodeKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Condition governing when an [`EdgeSpec`] may be traversed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum EdgeCondition {
    /// Edge is always eligible when no more specific condition matches.
    #[default]
    Always,
    /// Edge is taken when the source node completes with [`OutcomeStatus::Success`].
    OnSuccess,
    /// Edge is taken when the source node exhausts retries or fails.
    OnFailure,
    /// Edge is taken when a [`NodeKind::RouterNode`] emits a matching route label.
    OnRoute(String),
    /// Edge is taken when a [`NodeKind::Gate`] is approved.
    OnGateApproved,
    /// Edge is taken when a [`NodeKind::Gate`] is rejected.
    OnGateRejected,
}

impl EdgeCondition {
    /// Returns a human-readable label for telemetry (`edge.taken`) and RON metadata.
    #[must_use]
    pub fn label(&self) -> String {
        match self {
            Self::Always => "always".to_owned(),
            Self::OnSuccess => "on_success".to_owned(),
            Self::OnFailure => "on_failure".to_owned(),
            Self::OnRoute(route) => format!("on_route:{route}"),
            Self::OnGateApproved => "on_gate_approved".to_owned(),
            Self::OnGateRejected => "on_gate_rejected".to_owned(),
        }
    }
}

/// Resource and retry bounds enforced across a graph execution run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionBudget {
    /// Maximum total node turns allowed in a single run.
    pub max_turns: u32,
    /// Maximum cumulative wall-clock seconds allowed in a single run.
    pub max_wall_secs: u64,
    /// Maximum cumulative token budget allowed in a single run.
    pub max_tokens: u64,
    /// Maximum retries permitted per node (capped by this global ceiling).
    pub max_retries: u32,
}

impl Default for ExecutionBudget {
    fn default() -> Self {
        Self {
            max_turns: 25,
            max_wall_secs: 300,
            max_tokens: 128_000,
            max_retries: 3,
        }
    }
}

/// Static specification of a single node in a [`GraphSpec`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeSpec {
    /// Unique node identifier within the graph.
    pub id: String,
    /// Execution classification of the node.
    pub kind: NodeKind,
    /// Optional per-node retry ceiling (clamped to [`ExecutionBudget::max_retries`]).
    #[serde(default)]
    pub max_retries: Option<u32>,
    /// Base backoff in milliseconds for exponential retry scheduling.
    #[serde(default)]
    pub backoff_ms: u64,
    /// Arbitrary RON-persisted node metadata.
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

/// Directed edge connecting two nodes in a [`GraphSpec`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeSpec {
    /// Source node identifier.
    pub from: String,
    /// Destination node identifier.
    pub to: String,
    /// Guard condition for traversing this edge.
    #[serde(default)]
    pub condition: EdgeCondition,
    /// Optional explicit label overriding [`EdgeCondition::label`].
    #[serde(default)]
    pub label: Option<String>,
    /// Arbitrary RON-persisted edge metadata.
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

impl EdgeSpec {
    /// Returns the effective label used for `edge.taken` telemetry.
    #[must_use]
    pub fn effective_label(&self) -> String {
        self.label
            .clone()
            .unwrap_or_else(|| format!("{}->{}({})", self.from, self.to, self.condition.label()))
    }
}

/// Complete RON-serializable workflow graph definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphSpec {
    /// Stable graph identifier (`graph.id`).
    pub id: String,
    /// Identifier of the initial node executed when a run starts.
    pub entry_node: String,
    /// All nodes belonging to this graph.
    pub nodes: Vec<NodeSpec>,
    /// Directed edges connecting nodes in [`Self::nodes`].
    pub edges: Vec<EdgeSpec>,
    /// Budget constraints enforced during execution.
    #[serde(default)]
    pub budget: ExecutionBudget,
    /// Graph-level RON metadata.
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

impl GraphSpec {
    /// Parses a [`GraphSpec`] from RON source text.
    ///
    /// # Errors
    /// Returns an error if RON parsing fails or [`Self::validate`] rejects the graph.
    pub fn from_ron_str(source: &str) -> Result<Self> {
        let spec: Self =
            ron::from_str(source).context("Failed to parse GraphSpec from RON string")?;
        spec.validate()?;
        Ok(spec)
    }

    /// Serializes this [`GraphSpec`] to pretty-printed RON.
    ///
    /// # Errors
    /// Returns an error if RON serialization fails.
    pub fn to_ron_pretty(&self) -> Result<String> {
        to_string_pretty(self, PrettyConfig::default())
            .context("Failed to serialize GraphSpec to pretty RON")
    }

    /// Validates structural invariants of the graph specification.
    ///
    /// # Errors
    /// Returns an error if `id` is empty, node IDs are duplicated, `entry_node` is
    /// missing, or any edge references an unknown node.
    pub fn validate(&self) -> Result<()> {
        ensure!(!self.id.trim().is_empty(), "GraphSpec.id must not be empty");
        ensure!(
            !self.nodes.is_empty(),
            "GraphSpec '{}' must contain at least one node",
            self.id
        );

        let mut seen = BTreeSet::new();
        for node in &self.nodes {
            ensure!(
                !node.id.trim().is_empty(),
                "GraphSpec '{}' contains a node with an empty id",
                self.id
            );
            ensure!(
                seen.insert(node.id.as_str()),
                "GraphSpec '{}' contains duplicate node id '{}'",
                self.id,
                node.id
            );
        }

        ensure!(
            seen.contains(self.entry_node.as_str()),
            "GraphSpec '{}' entry_node '{}' does not exist in nodes",
            self.id,
            self.entry_node
        );

        for edge in &self.edges {
            ensure!(
                seen.contains(edge.from.as_str()),
                "GraphSpec '{}' edge source '{}' does not exist",
                self.id,
                edge.from
            );
            ensure!(
                seen.contains(edge.to.as_str()),
                "GraphSpec '{}' edge target '{}' does not exist",
                self.id,
                edge.to
            );
        }

        Ok(())
    }

    /// Looks up a [`NodeSpec`] by identifier.
    #[must_use]
    pub fn node(&self, id: &str) -> Option<&NodeSpec> {
        self.nodes.iter().find(|node| node.id == id)
    }

    /// Returns all outgoing [`EdgeSpec`] references from `from`.
    #[must_use]
    pub fn edges_from(&self, from: &str) -> Vec<&EdgeSpec> {
        self.edges.iter().filter(|edge| edge.from == from).collect()
    }
}

// ============================================================================
// Pure State, Outcome, and Action Contracts
// ============================================================================

/// Lifecycle status of a graph run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum GraphRunStatus {
    /// Run is actively progressing.
    Running,
    /// Run is paused at a [`NodeKind::Gate`] waiting for external decision.
    AwaitingGate,
    /// Run reached a [`NodeKind::Terminal`] node and completed successfully.
    Completed,
    /// Run terminated due to an unrecoverable error or budget exhaustion.
    Failed,
}

/// Barrier state tracking parallel [`NodeKind::FanOut`] branches before [`NodeKind::Join`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FanOutBarrier {
    /// Node that initiated the fan-out.
    pub parent_node_id: String,
    /// Target join node waiting on all branches.
    pub join_node_id: String,
    /// Branch node identifiers expected to complete.
    pub expected_branches: Vec<String>,
    /// Completed branch outputs keyed by branch node identifier.
    pub completed_branches: BTreeMap<String, Option<String>>,
    /// Epoch in which the fan-out was dispatched.
    pub epoch: u64,
}

impl FanOutBarrier {
    /// Returns `true` when every expected branch has recorded completion.
    #[must_use]
    pub fn is_satisfied(&self) -> bool {
        self.expected_branches
            .iter()
            .all(|branch| self.completed_branches.contains_key(branch))
    }
}

/// Serializable state of an in-flight or completed graph execution run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphState {
    /// Graph specification identifier (`graph.id`).
    pub graph_id: String,
    /// Unique run identifier (`graph.run_id`).
    pub run_id: String,
    /// Node currently scheduled or executing.
    pub current_node: String,
    /// Monotonically increasing transition epoch for fencing stale outcomes.
    pub epoch: u64,
    /// Total turns consumed so far.
    pub turns_used: u32,
    /// Total tokens consumed so far.
    pub tokens_used: u64,
    /// Cumulative wall-clock seconds elapsed across node executions.
    pub elapsed_wall_secs: u64,
    /// Retry counts keyed by node identifier.
    pub node_retries: BTreeMap<String, u32>,
    /// Ordered list of nodes that have completed.
    pub completed_nodes: Vec<String>,
    /// Active fan-out/join barriers keyed by join node identifier.
    pub active_barriers: BTreeMap<String, FanOutBarrier>,
    /// Last edge label traversed during transition.
    pub last_edge_taken: Option<String>,
    /// Output produced by the most recent node.
    pub last_output: Option<String>,
    /// Current lifecycle status of the run.
    pub status: GraphRunStatus,
}

impl GraphState {
    /// Initializes a fresh [`GraphState`] at `spec.entry_node` with `epoch = 1`.
    #[must_use]
    pub fn new(spec: &GraphSpec, run_id: impl Into<String>) -> Self {
        Self {
            graph_id: spec.id.clone(),
            run_id: run_id.into(),
            current_node: spec.entry_node.clone(),
            epoch: 1,
            turns_used: 0,
            tokens_used: 0,
            elapsed_wall_secs: 0,
            node_retries: BTreeMap::new(),
            completed_nodes: Vec::new(),
            active_barriers: BTreeMap::new(),
            last_edge_taken: None,
            last_output: None,
            status: GraphRunStatus::Running,
        }
    }

    /// Computes a deterministic idempotency key for `(run_id, node_id, epoch, attempt)`.
    #[must_use]
    pub fn idempotency_key_for(&self, node_id: &str, attempt: u32) -> String {
        format!("{}:{}:{}:{}", self.run_id, node_id, self.epoch, attempt)
    }
}

/// Outcome of a single branch executed inside a [`NodeKind::FanOut`] step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchOutcome {
    /// Identifier of the branch node.
    pub branch_node_id: String,
    /// Whether the branch succeeded.
    pub success: bool,
    /// Tokens consumed by the branch.
    #[serde(default)]
    pub tokens_used: u64,
    /// Wall-clock seconds elapsed for the branch.
    #[serde(default)]
    pub wall_secs_elapsed: u64,
    /// Optional branch output payload.
    #[serde(default)]
    pub output: Option<String>,
    /// Optional failure reason if `success == false`.
    #[serde(default)]
    pub error: Option<String>,
}

/// Classification of a node execution result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum OutcomeStatus {
    /// Node completed normally.
    Success,
    /// Transient failure eligible for bounded retry with backoff.
    RetryableError {
        /// Human-readable error description.
        reason: String,
    },
    /// Unrecoverable failure.
    FatalError {
        /// Human-readable error description.
        reason: String,
    },
    /// Router node selected a named route label.
    Route {
        /// Route label matching [`EdgeCondition::OnRoute`].
        label: String,
    },
    /// Gate node is awaiting external approval.
    GatePending {
        /// Gate identifier or prompt name.
        gate_name: String,
    },
    /// Gate was approved externally.
    GateApproved,
    /// Gate was rejected externally.
    GateRejected {
        /// Rejection reason.
        reason: String,
    },
    /// All branches of a [`NodeKind::FanOut`] completed.
    FanOutCompleted {
        /// Outcomes for each branch node.
        branch_outcomes: Vec<BranchOutcome>,
    },
}

/// Result returned by an [`ActivityExecutor`] for a single node execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeOutcome {
    /// Identifier of the executed node.
    pub node_id: String,
    /// Epoch in which the node was dispatched.
    pub epoch: u64,
    /// Idempotency key supplied to the activity.
    pub idempotency_key: String,
    /// Execution outcome classification.
    pub status: OutcomeStatus,
    /// Tokens consumed by this node execution.
    #[serde(default)]
    pub tokens_used: u64,
    /// Wall-clock seconds elapsed during this node execution.
    #[serde(default)]
    pub wall_secs_elapsed: u64,
    /// Optional output payload produced by the node.
    #[serde(default)]
    pub output: Option<String>,
}

/// Branch dispatch descriptor emitted by [`CoordinatorAction::FanOut`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FanOutBranch {
    /// Target branch node identifier.
    pub node_id: String,
    /// Kind of the branch node.
    pub node_kind: NodeKind,
    /// Deterministic idempotency key for this branch execution.
    pub idempotency_key: String,
}

/// Pure transition command returned by [`ExecutionCoordinator::transition`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CoordinatorAction {
    /// Dispatch the next node for execution.
    DispatchNode {
        /// Target node identifier.
        node_id: String,
        /// Target node kind.
        node_kind: NodeKind,
        /// Updated run epoch.
        epoch: u64,
        /// Deterministic idempotency key for the dispatched node.
        idempotency_key: String,
        /// Edge label traversed to reach this node.
        edge_taken: Option<String>,
    },
    /// Pause execution at a gate pending external approval.
    AwaitGate {
        /// Gate node identifier.
        node_id: String,
        /// Gate name.
        gate_name: String,
        /// Updated run epoch.
        epoch: u64,
        /// Idempotency key associated with the gate wait.
        idempotency_key: String,
    },
    /// Retry the current node after an exponential backoff delay.
    RetryWithBackoff {
        /// Node identifier to retry.
        node_id: String,
        /// Node kind.
        node_kind: NodeKind,
        /// 1-based retry attempt number.
        attempt: u32,
        /// Backoff delay in milliseconds.
        backoff_ms: u64,
        /// Updated run epoch.
        epoch: u64,
        /// Deterministic idempotency key for this retry attempt.
        idempotency_key: String,
    },
    /// Execute a set of parallel branches and synchronize at a join barrier.
    FanOut {
        /// Initiating fan-out node identifier.
        parent_node_id: String,
        /// Branch descriptors to execute concurrently.
        branches: Vec<FanOutBranch>,
        /// Join node identifier where all branches converge.
        join_node_id: String,
        /// Updated run epoch.
        epoch: u64,
    },
    /// Complete the graph run at a terminal node.
    Complete {
        /// Terminal node identifier.
        terminal_node_id: String,
        /// Final output payload.
        output: Option<String>,
        /// Updated run epoch.
        epoch: u64,
        /// Final edge label if applicable.
        edge_taken: Option<String>,
    },
    /// Fail the graph run.
    Fail {
        /// Node identifier where failure occurred.
        node_id: String,
        /// Human-readable failure reason.
        reason: String,
        /// Updated run epoch.
        epoch: u64,
    },
}

// ============================================================================
// ExecutionCoordinator & LocalExecutionCoordinator
// ============================================================================

/// Pure, deterministic state-machine contract for graph orchestration.
///
/// Implementations MUST NOT perform I/O, sleep, or acquire external locks inside
/// [`ExecutionCoordinator::transition`]. This keeps the transition function
/// deterministic and directly portable to Temporal workflow replay.
pub trait ExecutionCoordinator: Send + Sync {
    /// Returns the coordinator kind identifier (`"local"`, `"temporal"`, etc.).
    fn coordinator_kind(&self) -> &'static str;

    /// Computes the next [`CoordinatorAction`] from `(spec, state, outcome)`.
    ///
    /// # Errors
    /// Returns an error if the graph specification is structurally inconsistent
    /// with the active state.
    fn transition(
        &self,
        spec: &GraphSpec,
        state: &mut GraphState,
        outcome: NodeOutcome,
    ) -> Result<CoordinatorAction>;
}

/// Pure-Rust local [`ExecutionCoordinator`] implementation.
#[derive(Debug, Default, Clone, Copy)]
pub struct LocalExecutionCoordinator;

impl ExecutionCoordinator for LocalExecutionCoordinator {
    fn coordinator_kind(&self) -> &'static str {
        "local"
    }

    fn transition(
        &self,
        spec: &GraphSpec,
        state: &mut GraphState,
        outcome: NodeOutcome,
    ) -> Result<CoordinatorAction> {
        if outcome.node_id != state.current_node {
            state.status = GraphRunStatus::Failed;
            return Ok(CoordinatorAction::Fail {
                node_id: outcome.node_id.clone(),
                reason: format!(
                    "Outcome node '{}' does not match current_node '{}'",
                    outcome.node_id, state.current_node
                ),
                epoch: state.epoch,
            });
        }
        if outcome.epoch != state.epoch {
            state.status = GraphRunStatus::Failed;
            return Ok(CoordinatorAction::Fail {
                node_id: outcome.node_id,
                reason: format!(
                    "Stale epoch {} rejected; active epoch is {}",
                    outcome.epoch, state.epoch
                ),
                epoch: state.epoch,
            });
        }

        let current_spec = spec.node(&state.current_node).with_context(|| {
            format!(
                "Current node '{}' missing from GraphSpec",
                state.current_node
            )
        })?;

        state.turns_used = state.turns_used.saturating_add(1);
        state.tokens_used = state.tokens_used.saturating_add(outcome.tokens_used);
        state.elapsed_wall_secs = state
            .elapsed_wall_secs
            .saturating_add(outcome.wall_secs_elapsed);
        if outcome.output.is_some() {
            state.last_output = outcome.output.clone();
        }

        if let Some(reason) = budget_exhaustion_reason(spec, state) {
            state.status = GraphRunStatus::Failed;
            state.epoch = state.epoch.saturating_add(1);
            return Ok(CoordinatorAction::Fail {
                node_id: outcome.node_id,
                reason,
                epoch: state.epoch,
            });
        }

        match outcome.status {
            OutcomeStatus::FatalError { reason } => {
                state.status = GraphRunStatus::Failed;
                state.epoch = state.epoch.saturating_add(1);
                Ok(CoordinatorAction::Fail {
                    node_id: outcome.node_id,
                    reason,
                    epoch: state.epoch,
                })
            }
            OutcomeStatus::RetryableError { reason } => {
                let effective_max_retries = current_spec
                    .max_retries
                    .unwrap_or(spec.budget.max_retries)
                    .min(spec.budget.max_retries);
                let attempts = state
                    .node_retries
                    .get(&outcome.node_id)
                    .copied()
                    .unwrap_or(0);

                if attempts < effective_max_retries {
                    let next_attempt = attempts.saturating_add(1);
                    state
                        .node_retries
                        .insert(outcome.node_id.clone(), next_attempt);
                    state.epoch = state.epoch.saturating_add(1);
                    let backoff_ms = current_spec
                        .backoff_ms
                        .saturating_mul(1u64 << attempts.min(10));
                    let idempotency_key = state.idempotency_key_for(&outcome.node_id, next_attempt);
                    return Ok(CoordinatorAction::RetryWithBackoff {
                        node_id: outcome.node_id,
                        node_kind: current_spec.kind,
                        attempt: next_attempt,
                        backoff_ms,
                        epoch: state.epoch,
                        idempotency_key,
                    });
                }

                if let Some(edge) = select_edge(spec, &outcome.node_id, &[EdgeCondition::OnFailure])
                {
                    return advance_along_edge(spec, state, edge);
                }

                state.status = GraphRunStatus::Failed;
                state.epoch = state.epoch.saturating_add(1);
                Ok(CoordinatorAction::Fail {
                    node_id: outcome.node_id,
                    reason: format!("Retry budget exhausted ({effective_max_retries}): {reason}"),
                    epoch: state.epoch,
                })
            }
            OutcomeStatus::GatePending { gate_name } => {
                state.status = GraphRunStatus::AwaitingGate;
                state.epoch = state.epoch.saturating_add(1);
                let idempotency_key = state.idempotency_key_for(&outcome.node_id, 0);
                Ok(CoordinatorAction::AwaitGate {
                    node_id: outcome.node_id,
                    gate_name,
                    epoch: state.epoch,
                    idempotency_key,
                })
            }
            OutcomeStatus::GateApproved => {
                state.status = GraphRunStatus::Running;
                state.completed_nodes.push(outcome.node_id.clone());
                let edge = select_edge(
                    spec,
                    &outcome.node_id,
                    &[
                        EdgeCondition::OnGateApproved,
                        EdgeCondition::OnSuccess,
                        EdgeCondition::Always,
                    ],
                )
                .with_context(|| {
                    format!(
                        "Gate node '{}' approved but has no outgoing edge",
                        outcome.node_id
                    )
                })?;
                advance_along_edge(spec, state, edge)
            }
            OutcomeStatus::GateRejected { reason } => {
                if let Some(edge) = select_edge(
                    spec,
                    &outcome.node_id,
                    &[EdgeCondition::OnGateRejected, EdgeCondition::OnFailure],
                ) {
                    state.status = GraphRunStatus::Running;
                    return advance_along_edge(spec, state, edge);
                }
                state.status = GraphRunStatus::Failed;
                state.epoch = state.epoch.saturating_add(1);
                Ok(CoordinatorAction::Fail {
                    node_id: outcome.node_id,
                    reason: format!("Gate rejected: {reason}"),
                    epoch: state.epoch,
                })
            }
            OutcomeStatus::Route { label } => {
                state.completed_nodes.push(outcome.node_id.clone());
                let edge = select_edge(
                    spec,
                    &outcome.node_id,
                    &[EdgeCondition::OnRoute(label.clone()), EdgeCondition::Always],
                )
                .with_context(|| {
                    format!(
                        "Router node '{}' emitted route '{}' with no matching edge",
                        outcome.node_id, label
                    )
                })?;
                advance_along_edge(spec, state, edge)
            }
            OutcomeStatus::FanOutCompleted { branch_outcomes } => {
                let Some((join_node_id, mut barrier)) = state
                    .active_barriers
                    .iter()
                    .find(|(_, b)| b.parent_node_id == outcome.node_id)
                    .map(|(k, v)| (k.clone(), v.clone()))
                else {
                    state.status = GraphRunStatus::Failed;
                    state.epoch = state.epoch.saturating_add(1);
                    return Ok(CoordinatorAction::Fail {
                        node_id: outcome.node_id,
                        reason: "No active FanOutBarrier found for FanOutCompleted".to_owned(),
                        epoch: state.epoch,
                    });
                };

                for branch in branch_outcomes {
                    state.tokens_used = state.tokens_used.saturating_add(branch.tokens_used);
                    state.elapsed_wall_secs = state
                        .elapsed_wall_secs
                        .saturating_add(branch.wall_secs_elapsed);
                    if !branch.success {
                        state.status = GraphRunStatus::Failed;
                        state.epoch = state.epoch.saturating_add(1);
                        return Ok(CoordinatorAction::Fail {
                            node_id: branch.branch_node_id,
                            reason: branch
                                .error
                                .unwrap_or_else(|| "FanOut branch failed".to_owned()),
                            epoch: state.epoch,
                        });
                    }
                    barrier
                        .completed_branches
                        .insert(branch.branch_node_id.clone(), branch.output);
                }

                if let Some(reason) = budget_exhaustion_reason(spec, state) {
                    state.status = GraphRunStatus::Failed;
                    state.epoch = state.epoch.saturating_add(1);
                    return Ok(CoordinatorAction::Fail {
                        node_id: outcome.node_id,
                        reason,
                        epoch: state.epoch,
                    });
                }

                if !barrier.is_satisfied() {
                    state.active_barriers.insert(join_node_id, barrier);
                    state.status = GraphRunStatus::Failed;
                    state.epoch = state.epoch.saturating_add(1);
                    return Ok(CoordinatorAction::Fail {
                        node_id: outcome.node_id,
                        reason: "FanOut barrier incomplete after FanOutCompleted".to_owned(),
                        epoch: state.epoch,
                    });
                }

                state.active_barriers.remove(&join_node_id);
                state.completed_nodes.push(outcome.node_id.clone());
                for branch_id in &barrier.expected_branches {
                    state.completed_nodes.push(branch_id.clone());
                }

                let join_spec = spec.node(&join_node_id).with_context(|| {
                    format!("Join node '{join_node_id}' missing from GraphSpec")
                })?;

                if state.turns_used >= spec.budget.max_turns {
                    state.status = GraphRunStatus::Failed;
                    state.epoch = state.epoch.saturating_add(1);
                    return Ok(CoordinatorAction::Fail {
                        node_id: join_node_id,
                        reason: format!(
                            "ExecutionBudget exhausted: max_turns ({}) reached before join dispatch",
                            spec.budget.max_turns
                        ),
                        epoch: state.epoch,
                    });
                }

                state.epoch = state.epoch.saturating_add(1);
                state.current_node = join_node_id.clone();
                let edge_taken = Some(format!("barrier->{join_node_id}"));
                state.last_edge_taken = edge_taken.clone();
                let idempotency_key = state.idempotency_key_for(&join_node_id, 0);
                Ok(CoordinatorAction::DispatchNode {
                    node_id: join_node_id,
                    node_kind: join_spec.kind,
                    epoch: state.epoch,
                    idempotency_key,
                    edge_taken,
                })
            }
            OutcomeStatus::Success => {
                if current_spec.kind == NodeKind::Terminal {
                    state.completed_nodes.push(outcome.node_id.clone());
                    state.status = GraphRunStatus::Completed;
                    state.epoch = state.epoch.saturating_add(1);
                    return Ok(CoordinatorAction::Complete {
                        terminal_node_id: outcome.node_id,
                        output: state.last_output.clone(),
                        epoch: state.epoch,
                        edge_taken: state.last_edge_taken.clone(),
                    });
                }

                if current_spec.kind == NodeKind::FanOut {
                    return plan_fan_out(spec, state, &outcome.node_id);
                }

                state.completed_nodes.push(outcome.node_id.clone());
                let edge = select_edge(
                    spec,
                    &outcome.node_id,
                    &[EdgeCondition::OnSuccess, EdgeCondition::Always],
                )
                .with_context(|| {
                    format!(
                        "Node '{}' ({}) succeeded but has no outgoing edge",
                        outcome.node_id, current_spec.kind
                    )
                })?;
                advance_along_edge(spec, state, edge)
            }
        }
    }
}

fn budget_exhaustion_reason(spec: &GraphSpec, state: &GraphState) -> Option<String> {
    if state.turns_used > spec.budget.max_turns {
        return Some(format!(
            "ExecutionBudget exhausted: turns_used {} > max_turns {}",
            state.turns_used, spec.budget.max_turns
        ));
    }
    if state.tokens_used > spec.budget.max_tokens {
        return Some(format!(
            "ExecutionBudget exhausted: tokens_used {} > max_tokens {}",
            state.tokens_used, spec.budget.max_tokens
        ));
    }
    if state.elapsed_wall_secs > spec.budget.max_wall_secs {
        return Some(format!(
            "ExecutionBudget exhausted: elapsed_wall_secs {} > max_wall_secs {}",
            state.elapsed_wall_secs, spec.budget.max_wall_secs
        ));
    }
    None
}

fn select_edge<'a>(
    spec: &'a GraphSpec,
    from: &str,
    preferred_conditions: &[EdgeCondition],
) -> Option<&'a EdgeSpec> {
    let outgoing = spec.edges_from(from);
    for cond in preferred_conditions {
        if let Some(edge) = outgoing.iter().find(|edge| &edge.condition == cond) {
            return Some(*edge);
        }
    }
    None
}

fn advance_along_edge(
    spec: &GraphSpec,
    state: &mut GraphState,
    edge: &EdgeSpec,
) -> Result<CoordinatorAction> {
    if state.turns_used >= spec.budget.max_turns {
        state.status = GraphRunStatus::Failed;
        state.epoch = state.epoch.saturating_add(1);
        return Ok(CoordinatorAction::Fail {
            node_id: edge.to.clone(),
            reason: format!(
                "ExecutionBudget exhausted: max_turns ({}) reached before dispatching '{}'",
                spec.budget.max_turns, edge.to
            ),
            epoch: state.epoch,
        });
    }

    let next_spec = spec
        .node(&edge.to)
        .with_context(|| format!("Target node '{}' missing from GraphSpec", edge.to))?;
    let edge_label = edge.effective_label();
    state.epoch = state.epoch.saturating_add(1);
    state.current_node = next_spec.id.clone();
    state.last_edge_taken = Some(edge_label.clone());
    let attempt = state.node_retries.get(&next_spec.id).copied().unwrap_or(0);
    let idempotency_key = state.idempotency_key_for(&next_spec.id, attempt);

    Ok(CoordinatorAction::DispatchNode {
        node_id: next_spec.id.clone(),
        node_kind: next_spec.kind,
        epoch: state.epoch,
        idempotency_key,
        edge_taken: Some(edge_label),
    })
}

fn plan_fan_out(
    spec: &GraphSpec,
    state: &mut GraphState,
    parent_node_id: &str,
) -> Result<CoordinatorAction> {
    let outgoing = spec.edges_from(parent_node_id);
    ensure!(
        !outgoing.is_empty(),
        "FanOut node '{parent_node_id}' must have at least one outgoing branch edge"
    );

    let mut join_candidates = BTreeSet::new();
    let mut expected_branches = Vec::with_capacity(outgoing.len());
    let mut branches = Vec::with_capacity(outgoing.len());

    state.epoch = state.epoch.saturating_add(1);
    for edge in outgoing {
        let branch_spec = spec
            .node(&edge.to)
            .with_context(|| format!("FanOut branch node '{}' missing", edge.to))?;
        expected_branches.push(branch_spec.id.clone());
        branches.push(FanOutBranch {
            node_id: branch_spec.id.clone(),
            node_kind: branch_spec.kind,
            idempotency_key: state.idempotency_key_for(&branch_spec.id, 0),
        });

        for branch_out in spec.edges_from(&branch_spec.id) {
            if let Some(target) = spec.node(&branch_out.to)
                && target.kind == NodeKind::Join
            {
                join_candidates.insert(target.id.clone());
            }
        }
    }

    ensure!(
        join_candidates.len() == 1,
        "FanOut node '{parent_node_id}' branches must converge on exactly one Join node (found {})",
        join_candidates.len()
    );
    let join_node_id = join_candidates.into_iter().next().unwrap_or_default();

    state.active_barriers.insert(
        join_node_id.clone(),
        FanOutBarrier {
            parent_node_id: parent_node_id.to_owned(),
            join_node_id: join_node_id.clone(),
            expected_branches,
            completed_branches: BTreeMap::new(),
            epoch: state.epoch,
        },
    );

    Ok(CoordinatorAction::FanOut {
        parent_node_id: parent_node_id.to_owned(),
        branches,
        join_node_id,
        epoch: state.epoch,
    })
}

// ============================================================================
// ActivityExecutor (Isolated Side-Effecting I/O)
// ============================================================================

/// Input payload passed to [`ActivityExecutor::execute_node`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityRequest {
    /// Graph identifier (`graph.id`).
    pub graph_id: String,
    /// Run identifier (`graph.run_id`).
    pub run_id: String,
    /// Node specification to execute.
    pub node: NodeSpec,
    /// Active transition epoch.
    pub epoch: u64,
    /// Deterministic idempotency key for deduplicating external side effects.
    pub idempotency_key: String,
    /// 0-based retry attempt for this node.
    pub attempt: u32,
    /// Optional input carried from the previous node's output.
    pub input: Option<String>,
}

/// Side-effecting I/O boundary for graph node execution.
///
/// Inference HTTP calls, `shell_exec`, and remote NATS/MQTT/A2A/MCP calls live
/// behind this trait so a future `TemporalCoordinator` can wrap the exact same
/// handlers as Temporal Activities without rewriting [`crate::tools::ToolRouter`],
/// [`crate::hooks::HookDispatcher`], or [`crate::tools::shell_exec::ShellExecTool`].
#[async_trait]
pub trait ActivityExecutor: Send + Sync {
    /// Executes a single node activity and returns its [`NodeOutcome`].
    async fn execute_node(&self, request: ActivityRequest) -> Result<NodeOutcome>;
}

// ============================================================================
// Grafeo Snapshot Store (RON Edge/Node Metadata + GraphState)
// ============================================================================

/// Point-in-time snapshot persisted to Grafeo with RON-serialized state and metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrafeoSnapshot {
    /// Graph identifier.
    pub graph_id: String,
    /// Run identifier.
    pub run_id: String,
    /// Epoch at snapshot capture.
    pub epoch: u64,
    /// Pretty RON-serialized [`GraphState`].
    pub state_ron: String,
    /// Pretty RON-serialized [`NodeSpec`] metadata map.
    pub node_metadata_ron: String,
    /// Pretty RON-serialized [`EdgeSpec`] metadata list.
    pub edge_metadata_ron: String,
    /// RFC3339 timestamp when the snapshot was persisted.
    pub recorded_at: String,
}

impl GrafeoSnapshot {
    /// Builds a [`GrafeoSnapshot`] from `spec` and `state` using RON serialization.
    ///
    /// # Errors
    /// Returns an error if RON serialization fails.
    pub fn from_state(spec: &GraphSpec, state: &GraphState) -> Result<Self> {
        let state_ron = to_string_pretty(state, PrettyConfig::default())
            .context("Failed to serialize GraphState to RON")?;

        let node_meta: BTreeMap<&str, (&NodeKind, &BTreeMap<String, String>)> = spec
            .nodes
            .iter()
            .map(|n| (n.id.as_str(), (&n.kind, &n.metadata)))
            .collect();
        let node_metadata_ron = to_string_pretty(&node_meta, PrettyConfig::default())
            .context("Failed to serialize node metadata to RON")?;

        let edge_meta: Vec<(&str, &str, String, &BTreeMap<String, String>)> = spec
            .edges
            .iter()
            .map(|e| {
                (
                    e.from.as_str(),
                    e.to.as_str(),
                    e.effective_label(),
                    &e.metadata,
                )
            })
            .collect();
        let edge_metadata_ron = to_string_pretty(&edge_meta, PrettyConfig::default())
            .context("Failed to serialize edge metadata to RON")?;

        Ok(Self {
            graph_id: state.graph_id.clone(),
            run_id: state.run_id.clone(),
            epoch: state.epoch,
            state_ron,
            node_metadata_ron,
            edge_metadata_ron,
            recorded_at: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
        })
    }
}

/// Lightweight graph-run projection persisted to Grafeo with RON metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphRunProjection {
    /// Run identifier (`graph.run_id`).
    pub run_id: String,
    /// Current or last executed node identifier (`node.id`).
    pub node_id: String,
    /// Transition epoch.
    pub epoch: u64,
    /// Current run lifecycle status.
    pub status: GraphRunStatus,
    /// Last edge label traversed, if any.
    pub edge_taken: Option<String>,
    /// Pretty RON-serialized graph/node/edge metadata payload.
    pub metadata_ron: String,
}

impl GraphRunProjection {
    /// Builds a [`GraphRunProjection`] from `spec` and `state` with RON metadata.
    ///
    /// # Errors
    /// Returns an error if RON serialization fails.
    pub fn from_state(spec: &GraphSpec, state: &GraphState) -> Result<Self> {
        let metadata_ron = to_string_pretty(&spec.metadata, PrettyConfig::default())
            .context("Failed to serialize projection metadata to RON")?;
        Ok(Self {
            run_id: state.run_id.clone(),
            node_id: state.current_node.clone(),
            epoch: state.epoch,
            status: state.status,
            edge_taken: state.last_edge_taken.clone(),
            metadata_ron,
        })
    }
}

/// Synchronous local graph snapshot store contract.
///
/// Keeping this trait synchronous ensures internal mutex guards are always
/// dropped before [`LocalGraphRunner`] awaits I/O or dispatches hooks.
pub trait GrafeoStore: Send + Sync {
    /// Persists a [`GrafeoSnapshot`].
    ///
    /// # Errors
    /// Returns an error if persistence fails.
    fn persist_snapshot(&self, snapshot: GrafeoSnapshot) -> Result<()>;

    /// Loads the latest [`GrafeoSnapshot`] for `run_id`, if any.
    ///
    /// # Errors
    /// Returns an error if storage lookup fails.
    fn load_latest_snapshot(&self, run_id: &str) -> Result<Option<GrafeoSnapshot>>;

    /// Lists all [`GrafeoSnapshot`] records for `run_id` in epoch order.
    ///
    /// # Errors
    /// Returns an error if storage lookup fails.
    fn list_snapshots(&self, run_id: &str) -> Result<Vec<GrafeoSnapshot>>;

    /// Persists or updates a [`GraphRunProjection`] for `run_id`.
    ///
    /// # Errors
    /// Returns an error if projection persistence fails.
    fn persist_projection(&self, projection: GraphRunProjection) -> Result<()>;

    /// Loads the latest [`GraphRunProjection`] for `run_id`, if any.
    ///
    /// # Errors
    /// Returns an error if projection lookup fails.
    fn load_projection(&self, run_id: &str) -> Result<Option<GraphRunProjection>>;
}

/// Thread-safe in-memory [`GrafeoStore`] for deterministic tests and ephemeral runs.
#[derive(Debug, Default)]
pub struct InMemoryGrafeoStore {
    snapshots: Mutex<BTreeMap<String, Vec<GrafeoSnapshot>>>,
    projections: Mutex<BTreeMap<String, GraphRunProjection>>,
}

impl InMemoryGrafeoStore {
    /// Creates an empty [`InMemoryGrafeoStore`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl GrafeoStore for InMemoryGrafeoStore {
    fn persist_snapshot(&self, snapshot: GrafeoSnapshot) -> Result<()> {
        let mut guard = self
            .snapshots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .entry(snapshot.run_id.clone())
            .or_default()
            .push(snapshot);
        Ok(())
    }

    fn load_latest_snapshot(&self, run_id: &str) -> Result<Option<GrafeoSnapshot>> {
        let guard = self
            .snapshots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(guard.get(run_id).and_then(|list| list.last().cloned()))
    }

    fn list_snapshots(&self, run_id: &str) -> Result<Vec<GrafeoSnapshot>> {
        let guard = self
            .snapshots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(guard.get(run_id).cloned().unwrap_or_default())
    }

    fn persist_projection(&self, projection: GraphRunProjection) -> Result<()> {
        let mut guard = self
            .projections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.insert(projection.run_id.clone(), projection);
        Ok(())
    }

    fn load_projection(&self, run_id: &str) -> Result<Option<GraphRunProjection>> {
        let guard = self
            .projections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(guard.get(run_id).cloned())
    }
}

/// Pure-Rust embedded Stoolap-backed [`GrafeoStore`] persisting RON snapshots.
#[cfg(feature = "memory-stoolap")]
pub struct StoolapGrafeoStore {
    database: Mutex<Database>,
}

#[cfg(feature = "memory-stoolap")]
impl StoolapGrafeoStore {
    /// Opens an in-memory Stoolap Grafeo snapshot store and initializes its schema.
    ///
    /// # Errors
    /// Returns an error if Stoolap initialization or DDL execution fails.
    pub fn open_in_memory() -> Result<Self> {
        let database =
            Database::open_in_memory().context("Failed to open in-memory Stoolap Grafeo store")?;
        Self::from_database(database)
    }

    /// Opens a persistent Stoolap Grafeo snapshot store at `dsn` (e.g. `file:///path/to/db`).
    ///
    /// # Errors
    /// Returns an error if Stoolap initialization or DDL execution fails.
    pub fn open(dsn: &str) -> Result<Self> {
        let database = Database::open(dsn)
            .with_context(|| format!("Failed to open Stoolap Grafeo store at '{dsn}'"))?;
        Self::from_database(database)
    }

    fn from_database(database: Database) -> Result<Self> {
        database
            .execute(
                "CREATE TABLE IF NOT EXISTS grafeo_graph_snapshots (
                    id INTEGER PRIMARY KEY AUTO_INCREMENT,
                    graph_id TEXT NOT NULL,
                    run_id TEXT NOT NULL,
                    epoch INTEGER NOT NULL,
                    state_ron TEXT NOT NULL,
                    node_metadata_ron TEXT NOT NULL,
                    edge_metadata_ron TEXT NOT NULL,
                    recorded_at TEXT NOT NULL
                )",
                (),
            )
            .context("Failed to create grafeo_graph_snapshots table")?;
        database
            .execute(
                "CREATE TABLE IF NOT EXISTS grafeo_graph_projections (
                    id INTEGER PRIMARY KEY AUTO_INCREMENT,
                    run_id TEXT NOT NULL,
                    node_id TEXT NOT NULL,
                    epoch INTEGER NOT NULL,
                    status_ron TEXT NOT NULL,
                    edge_taken TEXT,
                    metadata_ron TEXT NOT NULL
                )",
                (),
            )
            .context("Failed to create grafeo_graph_projections table")?;
        Ok(Self {
            database: Mutex::new(database),
        })
    }
}

#[cfg(feature = "memory-stoolap")]
impl GrafeoStore for StoolapGrafeoStore {
    fn persist_snapshot(&self, snapshot: GrafeoSnapshot) -> Result<()> {
        let guard = self
            .database
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .execute(
                "INSERT INTO grafeo_graph_snapshots
                 (graph_id, run_id, epoch, state_ron, node_metadata_ron, edge_metadata_ron, recorded_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
                (
                    snapshot.graph_id.as_str(),
                    snapshot.run_id.as_str(),
                    snapshot.epoch as i64,
                    snapshot.state_ron.as_str(),
                    snapshot.node_metadata_ron.as_str(),
                    snapshot.edge_metadata_ron.as_str(),
                    snapshot.recorded_at.as_str(),
                ),
            )
            .context("Failed to insert Grafeo snapshot into Stoolap")?;
        Ok(())
    }

    fn load_latest_snapshot(&self, run_id: &str) -> Result<Option<GrafeoSnapshot>> {
        let mut all = self.list_snapshots(run_id)?;
        Ok(all.pop())
    }

    fn list_snapshots(&self, run_id: &str) -> Result<Vec<GrafeoSnapshot>> {
        let guard = self
            .database
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let rows = guard
            .query(
                "SELECT graph_id, run_id, epoch, state_ron, node_metadata_ron, edge_metadata_ron, recorded_at
                 FROM grafeo_graph_snapshots
                 WHERE run_id = $1
                 ORDER BY id ASC",
                (run_id,),
            )
            .context("Failed to query Grafeo snapshots from Stoolap")?;

        let mut snapshots = Vec::new();
        for row_result in rows {
            let row = row_result.context("Failed to read Grafeo snapshot row")?;
            let epoch: i64 = row.get(2)?;
            snapshots.push(GrafeoSnapshot {
                graph_id: row.get(0)?,
                run_id: row.get(1)?,
                epoch: epoch.max(0) as u64,
                state_ron: row.get(3)?,
                node_metadata_ron: row.get(4)?,
                edge_metadata_ron: row.get(5)?,
                recorded_at: row.get(6)?,
            });
        }
        Ok(snapshots)
    }

    fn persist_projection(&self, projection: GraphRunProjection) -> Result<()> {
        let status_ron =
            ron::to_string(&projection.status).context("Failed to serialize GraphRunStatus")?;
        let guard = self
            .database
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .execute(
                "INSERT INTO grafeo_graph_projections
                 (run_id, node_id, epoch, status_ron, edge_taken, metadata_ron)
                 VALUES ($1, $2, $3, $4, $5, $6)",
                (
                    projection.run_id.as_str(),
                    projection.node_id.as_str(),
                    projection.epoch as i64,
                    status_ron.as_str(),
                    projection.edge_taken.as_deref(),
                    projection.metadata_ron.as_str(),
                ),
            )
            .context("Failed to insert Grafeo projection into Stoolap")?;
        Ok(())
    }

    fn load_projection(&self, run_id: &str) -> Result<Option<GraphRunProjection>> {
        let guard = self
            .database
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let rows = guard
            .query(
                "SELECT run_id, node_id, epoch, status_ron, edge_taken, metadata_ron
                 FROM grafeo_graph_projections
                 WHERE run_id = $1
                 ORDER BY id DESC
                 LIMIT 1",
                (run_id,),
            )
            .context("Failed to query Grafeo projection from Stoolap")?;

        if let Some(row_result) = rows.into_iter().next() {
            let row = row_result.context("Failed to read Grafeo projection row")?;
            let epoch: i64 = row.get(2)?;
            let status_ron: String = row.get(3)?;
            let status: GraphRunStatus =
                ron::from_str(&status_ron).context("Failed to parse GraphRunStatus RON")?;
            let edge_taken: Option<String> = row.get(4)?;
            return Ok(Some(GraphRunProjection {
                run_id: row.get(0)?,
                node_id: row.get(1)?,
                epoch: epoch.max(0) as u64,
                status,
                edge_taken,
                metadata_ron: row.get(5)?,
            }));
        }
        Ok(None)
    }
}

// ============================================================================
// LocalGraphRunner
// ============================================================================

/// Pure-Rust graph execution runner driving [`ExecutionCoordinator`],
/// [`ActivityExecutor`], [`GrafeoStore`], and [`HookDispatcher`].
///
/// Guarantees that no [`GrafeoStore`], `ToolRouter`, `TaskBackend`, or
/// worktree-index lock is held across `.await` points or [`HookDispatcher`]
/// callbacks.
pub struct LocalGraphRunner {
    coordinator: Arc<dyn ExecutionCoordinator>,
    executor: Arc<dyn ActivityExecutor>,
    store: Arc<dyn GrafeoStore>,
    hooks: Arc<HookDispatcher>,
}

impl LocalGraphRunner {
    /// Creates a new [`LocalGraphRunner`] with hooks disabled.
    #[must_use]
    pub fn new(
        coordinator: Arc<dyn ExecutionCoordinator>,
        executor: Arc<dyn ActivityExecutor>,
        store: Arc<dyn GrafeoStore>,
    ) -> Self {
        Self {
            coordinator,
            executor,
            store,
            hooks: Arc::new(HookDispatcher::disabled()),
        }
    }

    /// Creates a new [`LocalGraphRunner`] wired to an active [`HookDispatcher`].
    #[allow(dead_code)]
    #[must_use]
    pub(crate) fn with_hooks(
        coordinator: Arc<dyn ExecutionCoordinator>,
        executor: Arc<dyn ActivityExecutor>,
        store: Arc<dyn GrafeoStore>,
        hooks: Arc<HookDispatcher>,
    ) -> Self {
        Self {
            coordinator,
            executor,
            store,
            hooks,
        }
    }

    /// Executes `spec` from its entry node until completion, gate pause, or failure.
    ///
    /// # Errors
    /// Returns an error if `spec` is invalid, snapshot persistence fails, or an
    /// activity returns an unrecoverable transport/configuration error.
    #[instrument(
        name = "graph.run",
        skip(self, spec, run_id),
        fields(
            graph.id = %spec.id,
            graph.run_id = tracing::field::Empty,
            coordinator.kind = %self.coordinator.coordinator_kind(),
        )
    )]
    pub async fn run(&self, spec: &GraphSpec, run_id: impl Into<String>) -> Result<GraphState> {
        spec.validate()?;
        let run_id = run_id.into();
        tracing::Span::current().record("graph.run_id", run_id.as_str());

        let state = GraphState::new(spec, run_id);
        self.persist_state_snapshot(spec, &state)?;
        self.drive_loop(spec, state).await
    }

    /// Resumes a paused [`GraphRunStatus::AwaitingGate`] run with an approval decision.
    ///
    /// # Errors
    /// Returns an error if `state` is not awaiting a gate or transition/persistence fails.
    #[instrument(
        name = "graph.resume_gate",
        skip(self, spec, state),
        fields(
            graph.id = %spec.id,
            graph.run_id = %state.run_id,
            node.id = %state.current_node,
            coordinator.kind = %self.coordinator.coordinator_kind(),
            epoch = state.epoch as i64,
        )
    )]
    pub async fn resume_gate(
        &self,
        spec: &GraphSpec,
        mut state: GraphState,
        approved: bool,
        reason: Option<String>,
    ) -> Result<GraphState> {
        spec.validate()?;
        ensure!(
            state.status == GraphRunStatus::AwaitingGate,
            "Cannot resume gate for run '{}' with status {:?}",
            state.run_id,
            state.status
        );

        let idempotency_key = state.idempotency_key_for(&state.current_node, 0);
        let outcome = NodeOutcome {
            node_id: state.current_node.clone(),
            epoch: state.epoch,
            idempotency_key: idempotency_key.clone(),
            status: if approved {
                OutcomeStatus::GateApproved
            } else {
                OutcomeStatus::GateRejected {
                    reason: reason.unwrap_or_else(|| "rejected".to_owned()),
                }
            },
            tokens_used: 0,
            wall_secs_elapsed: 0,
            output: None,
        };

        let action = self.coordinator.transition(spec, &mut state, outcome)?;
        self.persist_state_snapshot(spec, &state)?;

        match action {
            CoordinatorAction::DispatchNode { .. } => self.drive_loop(spec, state).await,
            CoordinatorAction::Complete { .. } | CoordinatorAction::Fail { .. } => Ok(state),
            other => bail!("Unexpected CoordinatorAction after gate resume: {other:?}"),
        }
    }

    async fn drive_loop(&self, spec: &GraphSpec, mut state: GraphState) -> Result<GraphState> {
        let coordinator_kind = self.coordinator.coordinator_kind();
        let mut pending_fanout: Option<CoordinatorAction> = None;

        loop {
            if let Some(CoordinatorAction::FanOut {
                parent_node_id,
                branches,
                join_node_id,
                epoch,
            }) = pending_fanout.take()
            {
                let span = info_span!(
                    "graph.fanout",
                    graph.id = %spec.id,
                    graph.run_id = %state.run_id,
                    node.id = %parent_node_id,
                    node.kind = NodeKind::FanOut.as_str(),
                    edge.taken = %format!("fanout->{join_node_id}"),
                    coordinator.kind = coordinator_kind,
                    epoch = epoch as i64,
                    idempotency_key = %state.idempotency_key_for(&parent_node_id, 0),
                );

                let outcome = async {
                    let mut join_set = JoinSet::new();
                    for branch in branches {
                        let executor = Arc::clone(&self.executor);
                        let node_spec = spec.node(&branch.node_id).cloned();
                        let graph_id = spec.id.clone();
                        let run_id = state.run_id.clone();
                        let input = state.last_output.clone();
                        join_set.spawn(async move {
                            let Some(node) = node_spec else {
                                return BranchOutcome {
                                    branch_node_id: branch.node_id,
                                    success: false,
                                    tokens_used: 0,
                                    wall_secs_elapsed: 0,
                                    output: None,
                                    error: Some("Missing branch NodeSpec".to_owned()),
                                };
                            };
                            let req = ActivityRequest {
                                graph_id,
                                run_id,
                                node,
                                epoch,
                                idempotency_key: branch.idempotency_key,
                                attempt: 0,
                                input,
                            };
                            match executor.execute_node(req).await {
                                Ok(res) => match res.status {
                                    OutcomeStatus::Success => BranchOutcome {
                                        branch_node_id: res.node_id,
                                        success: true,
                                        tokens_used: res.tokens_used,
                                        wall_secs_elapsed: res.wall_secs_elapsed,
                                        output: res.output,
                                        error: None,
                                    },
                                    OutcomeStatus::FatalError { reason }
                                    | OutcomeStatus::RetryableError { reason } => BranchOutcome {
                                        branch_node_id: res.node_id,
                                        success: false,
                                        tokens_used: res.tokens_used,
                                        wall_secs_elapsed: res.wall_secs_elapsed,
                                        output: res.output,
                                        error: Some(reason),
                                    },
                                    other => BranchOutcome {
                                        branch_node_id: res.node_id,
                                        success: false,
                                        tokens_used: res.tokens_used,
                                        wall_secs_elapsed: res.wall_secs_elapsed,
                                        output: res.output,
                                        error: Some(format!(
                                            "Unsupported branch outcome in FanOut: {other:?}"
                                        )),
                                    },
                                },
                                Err(err) => BranchOutcome {
                                    branch_node_id: branch.node_id,
                                    success: false,
                                    tokens_used: 0,
                                    wall_secs_elapsed: 0,
                                    output: None,
                                    error: Some(err.to_string()),
                                },
                            }
                        });
                    }

                    let mut branch_outcomes = Vec::new();
                    while let Some(res) = join_set.join_next().await {
                        match res {
                            Ok(branch_outcome) => branch_outcomes.push(branch_outcome),
                            Err(err) => branch_outcomes.push(BranchOutcome {
                                branch_node_id: "unknown".to_owned(),
                                success: false,
                                tokens_used: 0,
                                wall_secs_elapsed: 0,
                                output: None,
                                error: Some(format!(
                                    "FanOut branch task panicked/cancelled: {err}"
                                )),
                            }),
                        }
                    }
                    NodeOutcome {
                        node_id: parent_node_id.clone(),
                        epoch,
                        idempotency_key: state.idempotency_key_for(&parent_node_id, 0),
                        status: OutcomeStatus::FanOutCompleted { branch_outcomes },
                        tokens_used: 0,
                        wall_secs_elapsed: 0,
                        output: None,
                    }
                }
                .instrument(span)
                .await;

                let action = self.coordinator.transition(spec, &mut state, outcome)?;
                self.persist_state_snapshot(spec, &state)?;
                match action {
                    CoordinatorAction::DispatchNode { .. } => continue,
                    CoordinatorAction::Complete { .. } | CoordinatorAction::Fail { .. } => {
                        return Ok(state);
                    }
                    other => {
                        bail!("Unexpected CoordinatorAction after FanOutCompleted: {other:?}");
                    }
                }
            }

            let node_spec = spec
                .node(&state.current_node)
                .with_context(|| format!("Missing node '{}' in GraphSpec", state.current_node))?
                .clone();
            let attempt = state.node_retries.get(&node_spec.id).copied().unwrap_or(0);
            let idempotency_key = state.idempotency_key_for(&node_spec.id, attempt);
            let edge_taken = state
                .last_edge_taken
                .clone()
                .unwrap_or_else(|| "entry".to_owned());

            let node_span = info_span!(
                "graph.node",
                graph.id = %spec.id,
                graph.run_id = %state.run_id,
                node.id = %node_spec.id,
                node.kind = %node_spec.kind.as_str(),
                edge.taken = %edge_taken,
                coordinator.kind = coordinator_kind,
                epoch = state.epoch as i64,
                idempotency_key = %idempotency_key,
            );

            let outcome = async {
                // Hooks are invoked with zero locks held.
                let pre_hook = self
                    .hooks
                    .dispatch(HookContext {
                        event: HookEvent::PreToolUse.as_name().to_owned(),
                        tool_name: Some(format!("graph.{}", node_spec.kind.as_str())),
                        tool_input: Some(idempotency_key.clone()),
                        tool_output: None,
                        prompt: None,
                        subagent_name: Some(node_spec.id.clone()),
                        recovery: None,
                    })
                    .await;

                if pre_hook.decision == HookDecision::Deny {
                    return Ok(NodeOutcome {
                        node_id: node_spec.id.clone(),
                        epoch: state.epoch,
                        idempotency_key: idempotency_key.clone(),
                        status: OutcomeStatus::FatalError {
                            reason: pre_hook
                                .reason
                                .unwrap_or_else(|| "Blocked by PreToolUse hook".to_owned()),
                        },
                        tokens_used: 0,
                        wall_secs_elapsed: 0,
                        output: None,
                    });
                }

                let request = ActivityRequest {
                    graph_id: spec.id.clone(),
                    run_id: state.run_id.clone(),
                    node: node_spec.clone(),
                    epoch: state.epoch,
                    idempotency_key: idempotency_key.clone(),
                    attempt,
                    input: state.last_output.clone(),
                };

                let outcome = self.executor.execute_node(request).await?;

                let _post_hook = self
                    .hooks
                    .dispatch(HookContext {
                        event: HookEvent::PostToolUse.as_name().to_owned(),
                        tool_name: Some(format!("graph.{}", node_spec.kind.as_str())),
                        tool_input: Some(idempotency_key.clone()),
                        tool_output: outcome.output.clone(),
                        prompt: None,
                        subagent_name: Some(node_spec.id.clone()),
                        recovery: None,
                    })
                    .await;

                info!(
                    graph.id = %spec.id,
                    graph.run_id = %state.run_id,
                    node.id = %node_spec.id,
                    epoch = state.epoch as i64,
                    "Executed graph node activity"
                );
                Ok::<_, anyhow::Error>(outcome)
            }
            .instrument(node_span)
            .await?;

            let action = self.coordinator.transition(spec, &mut state, outcome)?;
            self.persist_state_snapshot(spec, &state)?;

            match action {
                CoordinatorAction::DispatchNode { .. } => {}
                CoordinatorAction::RetryWithBackoff { backoff_ms, .. } => {
                    if backoff_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    }
                }
                fanout @ CoordinatorAction::FanOut { .. } => {
                    pending_fanout = Some(fanout);
                }
                CoordinatorAction::AwaitGate { .. }
                | CoordinatorAction::Complete { .. }
                | CoordinatorAction::Fail { .. } => {
                    return Ok(state);
                }
            }
        }
    }

    #[instrument(
        name = "graph.snapshot",
        skip(self, spec, state),
        fields(
            graph.id = %spec.id,
            graph.run_id = %state.run_id,
            node.id = %state.current_node,
            coordinator.kind = %self.coordinator.coordinator_kind(),
            epoch = state.epoch as i64,
            grafeo.projection_status = tracing::field::Empty,
        )
    )]
    fn persist_state_snapshot(&self, spec: &GraphSpec, state: &GraphState) -> Result<()> {
        let snapshot = GrafeoSnapshot::from_state(spec, state)?;
        let projection = GraphRunProjection::from_state(spec, state)?;
        // Synchronous store calls acquire and drop any internal lock immediately.
        self.store.persist_snapshot(snapshot)?;
        match self.store.persist_projection(projection) {
            Ok(()) => {
                tracing::Span::current().record("grafeo.projection_status", "persisted");
                Ok(())
            }
            Err(err) => {
                tracing::Span::current().record("grafeo.projection_status", "error");
                Err(err)
            }
        }
    }
}

// ============================================================================
// Unit Tests & OpenTelemetry Verification
// ============================================================================

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use opentelemetry::Value;
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    use super::*;
    use crate::hooks::{
        HookConfig,
        config::{FailureMode, HookBackend, HookMatcher, HookRule},
        dispatcher::{NativeHook, NativeHookRegistry},
        runner::HookResponse,
    };

    fn sample_linear_spec() -> GraphSpec {
        GraphSpec {
            id: "linear-workflow".to_owned(),
            entry_node: "plan".to_owned(),
            nodes: vec![
                NodeSpec {
                    id: "plan".to_owned(),
                    kind: NodeKind::AgentLoop,
                    max_retries: Some(2),
                    backoff_ms: 0,
                    metadata: BTreeMap::from([("role".to_owned(), "planner".to_owned())]),
                },
                NodeSpec {
                    id: "exec".to_owned(),
                    kind: NodeKind::ShellNode,
                    max_retries: Some(1),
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
                    to: "exec".to_owned(),
                    condition: EdgeCondition::OnSuccess,
                    label: Some("plan_to_exec".to_owned()),
                    metadata: BTreeMap::new(),
                },
                EdgeSpec {
                    from: "exec".to_owned(),
                    to: "done".to_owned(),
                    condition: EdgeCondition::OnSuccess,
                    label: Some("exec_to_done".to_owned()),
                    metadata: BTreeMap::new(),
                },
            ],
            budget: ExecutionBudget {
                max_turns: 10,
                max_wall_secs: 60,
                max_tokens: 10_000,
                max_retries: 2,
            },
            metadata: BTreeMap::from([("owner".to_owned(), "local".to_owned())]),
        }
    }

    #[test]
    fn graph_spec_round_trips_through_ron() {
        let spec = sample_linear_spec();
        let ron_text = spec.to_ron_pretty().expect("serialize GraphSpec to RON");
        let parsed = GraphSpec::from_ron_str(&ron_text).expect("parse GraphSpec from RON");
        assert_eq!(parsed, spec);
    }

    #[test]
    fn pure_transition_determinism_produces_identical_actions() {
        let spec = sample_linear_spec();
        let coordinator = LocalExecutionCoordinator;

        let mut state_a = GraphState::new(&spec, "run-det");
        let mut state_b = GraphState::new(&spec, "run-det");

        let outcome = NodeOutcome {
            node_id: "plan".to_owned(),
            epoch: 1,
            idempotency_key: "run-det:plan:1:0".to_owned(),
            status: OutcomeStatus::Success,
            tokens_used: 150,
            wall_secs_elapsed: 2,
            output: Some("planned".to_owned()),
        };

        let action_a = coordinator
            .transition(&spec, &mut state_a, outcome.clone())
            .expect("transition A");
        let action_b = coordinator
            .transition(&spec, &mut state_b, outcome)
            .expect("transition B");

        assert_eq!(action_a, action_b);
        assert_eq!(state_a, state_b);
        assert_eq!(
            action_a,
            CoordinatorAction::DispatchNode {
                node_id: "exec".to_owned(),
                node_kind: NodeKind::ShellNode,
                epoch: 2,
                idempotency_key: "run-det:exec:2:0".to_owned(),
                edge_taken: Some("plan_to_exec".to_owned()),
            }
        );
    }

    #[test]
    fn execution_budget_exhaustion_fails_on_turns_tokens_and_wall_secs() {
        let coordinator = LocalExecutionCoordinator;

        // 1. Token exhaustion
        let mut spec_tokens = sample_linear_spec();
        spec_tokens.budget.max_tokens = 100;
        let mut state_tokens = GraphState::new(&spec_tokens, "run-tok");
        let action = coordinator
            .transition(
                &spec_tokens,
                &mut state_tokens,
                NodeOutcome {
                    node_id: "plan".to_owned(),
                    epoch: 1,
                    idempotency_key: "k1".to_owned(),
                    status: OutcomeStatus::Success,
                    tokens_used: 101,
                    wall_secs_elapsed: 1,
                    output: None,
                },
            )
            .expect("token budget transition");
        assert!(matches!(action, CoordinatorAction::Fail { .. }));
        assert_eq!(state_tokens.status, GraphRunStatus::Failed);

        // 2. Wall-seconds exhaustion
        let mut spec_wall = sample_linear_spec();
        spec_wall.budget.max_wall_secs = 5;
        let mut state_wall = GraphState::new(&spec_wall, "run-wall");
        let action = coordinator
            .transition(
                &spec_wall,
                &mut state_wall,
                NodeOutcome {
                    node_id: "plan".to_owned(),
                    epoch: 1,
                    idempotency_key: "k2".to_owned(),
                    status: OutcomeStatus::Success,
                    tokens_used: 10,
                    wall_secs_elapsed: 6,
                    output: None,
                },
            )
            .expect("wall budget transition");
        assert!(matches!(action, CoordinatorAction::Fail { .. }));
        assert_eq!(state_wall.status, GraphRunStatus::Failed);

        // 3. Max-turns exhaustion before next dispatch
        let mut spec_turns = sample_linear_spec();
        spec_turns.budget.max_turns = 1;
        let mut state_turns = GraphState::new(&spec_turns, "run-turns");
        let action = coordinator
            .transition(
                &spec_turns,
                &mut state_turns,
                NodeOutcome {
                    node_id: "plan".to_owned(),
                    epoch: 1,
                    idempotency_key: "k3".to_owned(),
                    status: OutcomeStatus::Success,
                    tokens_used: 10,
                    wall_secs_elapsed: 1,
                    output: None,
                },
            )
            .expect("turn budget transition");
        assert!(matches!(action, CoordinatorAction::Fail { .. }));
        assert_eq!(state_turns.status, GraphRunStatus::Failed);
    }

    #[test]
    fn retry_edge_bounds_respect_node_limit_and_fallback_on_failure_edge() {
        let mut spec = sample_linear_spec();
        spec.nodes[0].max_retries = Some(1);
        spec.nodes[0].backoff_ms = 25;
        spec.edges.push(EdgeSpec {
            from: "plan".to_owned(),
            to: "done".to_owned(),
            condition: EdgeCondition::OnFailure,
            label: Some("plan_fallback".to_owned()),
            metadata: BTreeMap::new(),
        });

        let coordinator = LocalExecutionCoordinator;
        let mut state = GraphState::new(&spec, "run-retry");

        // Attempt 1: RetryWithBackoff
        let attempt0_key = state.idempotency_key_for("plan", 0);
        let first = coordinator
            .transition(
                &spec,
                &mut state,
                NodeOutcome {
                    node_id: "plan".to_owned(),
                    epoch: 1,
                    idempotency_key: attempt0_key,
                    status: OutcomeStatus::RetryableError {
                        reason: "transient 503".to_owned(),
                    },
                    tokens_used: 0,
                    wall_secs_elapsed: 0,
                    output: None,
                },
            )
            .expect("first retry");
        assert_eq!(
            first,
            CoordinatorAction::RetryWithBackoff {
                node_id: "plan".to_owned(),
                node_kind: NodeKind::AgentLoop,
                attempt: 1,
                backoff_ms: 25,
                epoch: 2,
                idempotency_key: "run-retry:plan:2:1".to_owned(),
            }
        );

        // Attempt 2: Retry bound (1) exhausted -> follows OnFailure edge to "done"
        let second = coordinator
            .transition(
                &spec,
                &mut state,
                NodeOutcome {
                    node_id: "plan".to_owned(),
                    epoch: 2,
                    idempotency_key: "run-retry:plan:2:1".to_owned(),
                    status: OutcomeStatus::RetryableError {
                        reason: "still 503".to_owned(),
                    },
                    tokens_used: 0,
                    wall_secs_elapsed: 0,
                    output: None,
                },
            )
            .expect("fallback on failure");
        assert_eq!(
            second,
            CoordinatorAction::DispatchNode {
                node_id: "done".to_owned(),
                node_kind: NodeKind::Terminal,
                epoch: 3,
                idempotency_key: "run-retry:done:3:0".to_owned(),
                edge_taken: Some("plan_fallback".to_owned()),
            }
        );
    }

    struct FanOutMockExecutor;

    #[async_trait]
    impl ActivityExecutor for FanOutMockExecutor {
        async fn execute_node(&self, request: ActivityRequest) -> Result<NodeOutcome> {
            Ok(NodeOutcome {
                node_id: request.node.id.clone(),
                epoch: request.epoch,
                idempotency_key: request.idempotency_key,
                status: OutcomeStatus::Success,
                tokens_used: 10,
                wall_secs_elapsed: 1,
                output: Some(format!("ok:{}", request.node.id)),
            })
        }
    }

    #[cfg(feature = "memory-stoolap")]
    #[tokio::test]
    async fn fanout_join_barrier_completes_and_persists_stoolap_snapshots() {
        let spec = GraphSpec {
            id: "fanout-graph".to_owned(),
            entry_node: "split".to_owned(),
            nodes: vec![
                NodeSpec {
                    id: "split".to_owned(),
                    kind: NodeKind::FanOut,
                    max_retries: None,
                    backoff_ms: 0,
                    metadata: BTreeMap::new(),
                },
                NodeSpec {
                    id: "branch_a".to_owned(),
                    kind: NodeKind::A2aDelegate,
                    max_retries: None,
                    backoff_ms: 0,
                    metadata: BTreeMap::new(),
                },
                NodeSpec {
                    id: "branch_b".to_owned(),
                    kind: NodeKind::PubSubPublish,
                    max_retries: None,
                    backoff_ms: 0,
                    metadata: BTreeMap::new(),
                },
                NodeSpec {
                    id: "merge".to_owned(),
                    kind: NodeKind::Join,
                    max_retries: None,
                    backoff_ms: 0,
                    metadata: BTreeMap::new(),
                },
                NodeSpec {
                    id: "end".to_owned(),
                    kind: NodeKind::Terminal,
                    max_retries: None,
                    backoff_ms: 0,
                    metadata: BTreeMap::new(),
                },
            ],
            edges: vec![
                EdgeSpec {
                    from: "split".to_owned(),
                    to: "branch_a".to_owned(),
                    condition: EdgeCondition::Always,
                    label: None,
                    metadata: BTreeMap::new(),
                },
                EdgeSpec {
                    from: "split".to_owned(),
                    to: "branch_b".to_owned(),
                    condition: EdgeCondition::Always,
                    label: None,
                    metadata: BTreeMap::new(),
                },
                EdgeSpec {
                    from: "branch_a".to_owned(),
                    to: "merge".to_owned(),
                    condition: EdgeCondition::Always,
                    label: None,
                    metadata: BTreeMap::new(),
                },
                EdgeSpec {
                    from: "branch_b".to_owned(),
                    to: "merge".to_owned(),
                    condition: EdgeCondition::Always,
                    label: None,
                    metadata: BTreeMap::new(),
                },
                EdgeSpec {
                    from: "merge".to_owned(),
                    to: "end".to_owned(),
                    condition: EdgeCondition::OnSuccess,
                    label: Some("merge_to_end".to_owned()),
                    metadata: BTreeMap::new(),
                },
            ],
            budget: ExecutionBudget::default(),
            metadata: BTreeMap::new(),
        };

        let store = Arc::new(StoolapGrafeoStore::open_in_memory().expect("open Stoolap store"));
        let runner = LocalGraphRunner::new(
            Arc::new(LocalExecutionCoordinator),
            Arc::new(FanOutMockExecutor),
            store.clone(),
        );

        let final_state = runner
            .run(&spec, "run-fanout-1")
            .await
            .expect("run fanout graph");
        assert_eq!(final_state.status, GraphRunStatus::Completed);
        assert!(final_state.active_barriers.is_empty());
        assert!(final_state.completed_nodes.contains(&"branch_a".to_owned()));
        assert!(final_state.completed_nodes.contains(&"branch_b".to_owned()));
        assert!(final_state.completed_nodes.contains(&"merge".to_owned()));
        assert!(final_state.completed_nodes.contains(&"end".to_owned()));

        let snapshots = store
            .list_snapshots("run-fanout-1")
            .expect("list Stoolap snapshots");
        assert!(!snapshots.is_empty());
        let latest: GraphState = ron::from_str(&snapshots.last().unwrap().state_ron)
            .expect("deserialize latest GraphState RON");
        assert_eq!(latest.status, GraphRunStatus::Completed);
    }

    struct LockCheckingHook {
        grafeo_lock: Arc<Mutex<()>>,
        tool_router_lock: Arc<Mutex<()>>,
        task_backend_lock: Arc<Mutex<()>>,
        worktree_index_lock: Arc<Mutex<()>>,
        hook_calls: Arc<AtomicU32>,
    }

    #[async_trait]
    impl NativeHook for LockCheckingHook {
        async fn execute(&self, _context: HookContext) -> Result<HookResponse> {
            // Every subsystem lock MUST be released before HookDispatcher callbacks run.
            assert!(
                self.grafeo_lock.try_lock().is_ok(),
                "Grafeo lock must be released before hook callback"
            );
            assert!(
                self.tool_router_lock.try_lock().is_ok(),
                "ToolRouter lock must be released before hook callback"
            );
            assert!(
                self.task_backend_lock.try_lock().is_ok(),
                "TaskBackend lock must be released before hook callback"
            );
            assert!(
                self.worktree_index_lock.try_lock().is_ok(),
                "worktree-index lock must be released before hook callback"
            );
            self.hook_calls.fetch_add(1, Ordering::SeqCst);
            Ok(HookResponse::default())
        }
    }

    struct LockCheckingExecutor {
        grafeo_lock: Arc<Mutex<()>>,
        tool_router_lock: Arc<Mutex<()>>,
        task_backend_lock: Arc<Mutex<()>>,
        worktree_index_lock: Arc<Mutex<()>>,
    }

    #[async_trait]
    impl ActivityExecutor for LockCheckingExecutor {
        async fn execute_node(&self, request: ActivityRequest) -> Result<NodeOutcome> {
            // Acquire and immediately release locks before awaiting I/O.
            drop(self.tool_router_lock.lock().unwrap());
            drop(self.task_backend_lock.lock().unwrap());
            drop(self.worktree_index_lock.lock().unwrap());
            tokio::task::yield_now().await;
            assert!(self.grafeo_lock.try_lock().is_ok());

            Ok(NodeOutcome {
                node_id: request.node.id,
                epoch: request.epoch,
                idempotency_key: request.idempotency_key,
                status: OutcomeStatus::Success,
                tokens_used: 5,
                wall_secs_elapsed: 1,
                output: Some("done".to_owned()),
            })
        }
    }

    struct LockedGrafeoStore {
        inner: InMemoryGrafeoStore,
        grafeo_lock: Arc<Mutex<()>>,
    }

    impl GrafeoStore for LockedGrafeoStore {
        fn persist_snapshot(&self, snapshot: GrafeoSnapshot) -> Result<()> {
            let _guard = self.grafeo_lock.lock().unwrap();
            self.inner.persist_snapshot(snapshot)
        }

        fn load_latest_snapshot(&self, run_id: &str) -> Result<Option<GrafeoSnapshot>> {
            let _guard = self.grafeo_lock.lock().unwrap();
            self.inner.load_latest_snapshot(run_id)
        }

        fn list_snapshots(&self, run_id: &str) -> Result<Vec<GrafeoSnapshot>> {
            let _guard = self.grafeo_lock.lock().unwrap();
            self.inner.list_snapshots(run_id)
        }

        fn persist_projection(&self, projection: GraphRunProjection) -> Result<()> {
            let _guard = self.grafeo_lock.lock().unwrap();
            self.inner.persist_projection(projection)
        }

        fn load_projection(&self, run_id: &str) -> Result<Option<GraphRunProjection>> {
            let _guard = self.grafeo_lock.lock().unwrap();
            self.inner.load_projection(run_id)
        }
    }

    #[tokio::test]
    async fn lock_free_hooks_release_all_locks_before_await_and_hook_dispatch() {
        let grafeo_lock = Arc::new(Mutex::new(()));
        let tool_router_lock = Arc::new(Mutex::new(()));
        let task_backend_lock = Arc::new(Mutex::new(()));
        let worktree_index_lock = Arc::new(Mutex::new(()));
        let hook_calls = Arc::new(AtomicU32::new(0));

        let mut registry = NativeHookRegistry::default();
        registry.register(
            "lock-check",
            LockCheckingHook {
                grafeo_lock: Arc::clone(&grafeo_lock),
                tool_router_lock: Arc::clone(&tool_router_lock),
                task_backend_lock: Arc::clone(&task_backend_lock),
                worktree_index_lock: Arc::clone(&worktree_index_lock),
                hook_calls: Arc::clone(&hook_calls),
            },
        );
        let config = HookConfig {
            rules: vec![HookRule {
                id: "pre-check".to_owned(),
                name: "pre-check".to_owned(),
                event: HookEvent::PreToolUse,
                matcher: HookMatcher::default(),
                timeout_ms: 1000,
                failure_mode: FailureMode::FailClosed,
                backend: HookBackend::Native {
                    name: "lock-check".to_owned(),
                },
            }],
        };
        let hooks = Arc::new(HookDispatcher::from_config(config).with_native(registry));

        let store = Arc::new(LockedGrafeoStore {
            inner: InMemoryGrafeoStore::new(),
            grafeo_lock: Arc::clone(&grafeo_lock),
        });
        let executor = Arc::new(LockCheckingExecutor {
            grafeo_lock,
            tool_router_lock,
            task_backend_lock,
            worktree_index_lock,
        });
        let runner = LocalGraphRunner::with_hooks(
            Arc::new(LocalExecutionCoordinator),
            executor,
            store,
            hooks,
        );

        let spec = sample_linear_spec();
        let state = runner.run(&spec, "run-lock-free").await.expect("run graph");
        assert_eq!(state.status, GraphRunStatus::Completed);
        assert_eq!(hook_calls.load(Ordering::SeqCst), 3);
    }

    fn attribute<'a>(span: &'a SpanData, name: &str) -> Option<&'a Value> {
        span.attributes
            .iter()
            .find(|attribute| attribute.key.as_str() == name)
            .map(|attribute| &attribute.value)
    }

    fn assert_attr_present(span: &SpanData, name: &str) {
        assert!(
            attribute(span, name).is_some(),
            "span '{}' missing OTel attribute '{name}'",
            span.name
        );
    }

    #[tokio::test]
    async fn otel_graph_runner_emits_required_span_attributes() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("otel-graph-tests")));

        let store = Arc::new(InMemoryGrafeoStore::new());
        let runner = LocalGraphRunner::new(
            Arc::new(LocalExecutionCoordinator),
            Arc::new(FanOutMockExecutor),
            store,
        );
        let spec = sample_linear_spec();

        let state = tokio::time::timeout(
            Duration::from_secs(3),
            runner.run(&spec, "run-otel-1").with_subscriber(subscriber),
        )
        .await
        .expect("otel_graph_runner timed out after 3s")
        .expect("run graph under OTel subscriber");
        assert_eq!(state.status, GraphRunStatus::Completed);

        provider.force_flush().expect("flush spans");
        let spans = exporter.get_finished_spans().expect("get finished spans");
        provider.shutdown().expect("shutdown provider");

        let node_spans: Vec<&SpanData> = spans
            .iter()
            .filter(|span| span.name.as_ref() == "graph.node")
            .collect();
        assert_eq!(node_spans.len(), 3, "expected 3 graph.node spans");

        for span in node_spans {
            assert_attr_present(span, "graph.id");
            assert_attr_present(span, "graph.run_id");
            assert_attr_present(span, "node.id");
            assert_attr_present(span, "node.kind");
            assert_attr_present(span, "edge.taken");
            assert_attr_present(span, "coordinator.kind");
            assert_attr_present(span, "epoch");
            assert_attr_present(span, "idempotency_key");
        }
    }

    #[cfg(feature = "memory-stoolap")]
    #[tokio::test]
    async fn otel_grafeo_ron_projection_round_trips_and_emits_status_span() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry().with(
            tracing_opentelemetry::layer().with_tracer(provider.tracer("otel-projection-tests")),
        );

        let store = Arc::new(StoolapGrafeoStore::open_in_memory().expect("open Stoolap store"));
        let runner = LocalGraphRunner::new(
            Arc::new(LocalExecutionCoordinator),
            Arc::new(FanOutMockExecutor),
            store.clone(),
        );
        let spec = sample_linear_spec();

        let state = tokio::time::timeout(
            Duration::from_secs(3),
            runner.run(&spec, "run-proj-1").with_subscriber(subscriber),
        )
        .await
        .expect("otel_grafeo_ron_projection timed out after 3s")
        .expect("run graph");
        assert_eq!(state.status, GraphRunStatus::Completed);

        let proj = store
            .load_projection("run-proj-1")
            .expect("load projection")
            .expect("projection present");
        assert_eq!(proj.run_id, "run-proj-1");
        assert_eq!(proj.node_id, "done");
        assert_eq!(proj.status, GraphRunStatus::Completed);
        assert_eq!(proj.edge_taken.as_deref(), Some("exec_to_done"));
        let meta: BTreeMap<String, String> =
            ron::from_str(&proj.metadata_ron).expect("parse projection metadata RON");
        assert_eq!(meta.get("owner").map(String::as_str), Some("local"));

        provider.force_flush().expect("flush spans");
        let spans = exporter.get_finished_spans().expect("get finished spans");
        provider.shutdown().expect("shutdown provider");

        let snap_span = spans
            .iter()
            .find(|s| s.name.as_ref() == "graph.snapshot")
            .expect("graph.snapshot span");
        assert_attr_present(snap_span, "grafeo.projection_status");
    }
}
