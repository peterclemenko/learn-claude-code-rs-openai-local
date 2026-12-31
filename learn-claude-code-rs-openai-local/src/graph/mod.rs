//! Pluggable graph execution coordinator and pure-Rust local graph runner.
//!
//! Separates pure graph-transition bookkeeping ([`ExecutionCoordinator`]) from
//! side-effecting I/O ([`ActivityExecutor`]) and local snapshot persistence
//! ([`GrafeoStore`]), leaving a drop-in seam for a future `TemporalCoordinator`
//! crate.

pub mod coordinator;
pub mod transport;

pub use coordinator::{
    ActivityExecutor, ActivityRequest, BranchOutcome, CoordinatorAction, EdgeCondition, EdgeSpec,
    ExecutionBudget, ExecutionCoordinator, FanOutBarrier, FanOutBranch, GrafeoSnapshot,
    GrafeoStore, GraphRunProjection, GraphRunStatus, GraphSpec, GraphState, InMemoryGrafeoStore,
    LocalExecutionCoordinator, LocalGraphRunner, NodeKind, NodeOutcome, NodeSpec, OutcomeStatus,
    StoolapGrafeoStore,
};
pub use transport::{
    DeduplicationDecision, GraphEnvelope, IdempotencyLedger, InMemoryIdempotencyLedger,
    LiveTransportBackend, MultiHostTransportAdapter, ResolvedEndpoint, TransportBackend,
    TransportEndpointConfig, TransportKind, TransportManifest, TransportResponse,
    escape_remote_payload_as_toon,
};
