use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use agent_client_protocol::{
    Agent, Error as AcpError, Stdio,
    v1::schema::{
        AgentCapabilities, AuthenticateRequest, AuthenticateResponse, CancelNotification,
        CloseSessionRequest, CloseSessionResponse, ContentBlock, ContentChunk, Implementation,
        InitializeRequest, InitializeResponse, NewSessionRequest, NewSessionResponse,
        PromptRequest, PromptResponse, SessionId, SessionNotification, SessionUpdate, StopReason,
    },
};
use anyhow::{Result, bail};
use opentelemetry::{
    Context as OtelContext, KeyValue, global,
    propagation::{Extractor, Injector, TextMapPropagator},
    trace::FutureExt as OtelFutureExt,
    trace::{Span, Status, TraceContextExt, Tracer},
};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, error, info};

use crate::agent::Agent as HarnessAgent;

const MAX_QUEUED_TURNS: usize = 4;

tokio::task_local! {
    static TURN_CONTEXT: TurnContext;
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceHeaders {
    pub traceparent: Option<String>,
    pub tracestate: Option<String>,
}

#[derive(Clone, Debug)]
struct MapExtractor(BTreeMap<String, String>);

impl Extractor for MapExtractor {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(String::as_str).collect()
    }
}

#[derive(Default)]
struct MapInjector(BTreeMap<String, String>);

impl Injector for MapInjector {
    fn set(&mut self, key: &str, value: String) {
        self.0.insert(key.to_owned(), value);
    }
}

impl TraceHeaders {
    pub fn extract(&self) -> OtelContext {
        let mut values = BTreeMap::new();
        if let Some(value) = &self.traceparent {
            values.insert("traceparent".to_owned(), value.clone());
        }
        if let Some(value) = &self.tracestate {
            values.insert("tracestate".to_owned(), value.clone());
        }
        TraceContextPropagator::new().extract(&MapExtractor(values))
    }

    pub fn inject(context: &OtelContext) -> Self {
        let mut injector = MapInjector::default();
        TraceContextPropagator::new().inject_context(context, &mut injector);
        Self {
            traceparent: injector.0.remove("traceparent"),
            tracestate: injector.0.remove("tracestate"),
        }
    }
}

#[derive(Clone, Debug)]
struct TurnContext {
    headers: TraceHeaders,
    cwd: PathBuf,
}

pub(crate) fn current_trace_headers() -> Option<TraceHeaders> {
    TURN_CONTEXT
        .try_with(|context| context.headers.clone())
        .ok()
}

pub(crate) fn current_session_cwd() -> Option<PathBuf> {
    TURN_CONTEXT.try_with(|context| context.cwd.clone()).ok()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SwarmDispatch {
    pub run_id: String,
    pub node_id: String,
    pub turn_id: String,
    pub job_id: String,
    pub epoch: u64,
    pub trace_headers: TraceHeaders,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EdgeArtifact {
    Ok {
        output: String,
    },
    Error {
        kind: String,
        retryable: bool,
        message: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EdgeCondition {
    OnSuccess,
    OnError,
    Unguarded,
}

pub fn edge_is_unlocked(condition: EdgeCondition, artifact: &EdgeArtifact) -> bool {
    matches!(
        (condition, artifact),
        (EdgeCondition::OnSuccess, EdgeArtifact::Ok { .. })
            | (EdgeCondition::OnError, EdgeArtifact::Error { .. })
            | (EdgeCondition::Unguarded, _)
    )
}

pub fn epoch_is_current(expected: u64, received: u64) -> bool {
    expected == received
}

pub struct QueuedTurn {
    pub turn_id: String,
    pub prompt: String,
    pub cancellation: CancellationToken,
    trace_headers: TraceHeaders,
    status: mpsc::UnboundedSender<TurnStatus>,
    response: oneshot::Sender<std::result::Result<TurnResult, String>>,
}

struct TurnResult {
    response: PromptResponse,
    output: Option<String>,
    trace_headers: TraceHeaders,
}

struct TurnStatus {
    label: String,
    trace_headers: TraceHeaders,
}

#[derive(Clone)]
pub struct SessionState {
    pub cwd: PathBuf,
    pub epoch: u64,
    tx: mpsc::Sender<QueuedTurn>,
    active: Arc<Mutex<Option<CancellationToken>>>,
    pending: Arc<Mutex<BTreeMap<String, CancellationToken>>>,
    next_turn: Arc<AtomicU64>,
}

type EnqueueSuccess = (
    String,
    oneshot::Receiver<std::result::Result<TurnResult, String>>,
);

type EnqueueResult =
    std::result::Result<EnqueueSuccess, Box<mpsc::error::TrySendError<QueuedTurn>>>;

impl SessionState {
    fn new(cwd: PathBuf, agent: Arc<HarnessAgent>, session_id: SessionId, epoch: u64) -> Self {
        let (tx, mut rx) = mpsc::channel::<QueuedTurn>(MAX_QUEUED_TURNS);
        let active = Arc::new(Mutex::new(None));
        let worker_active = Arc::clone(&active);
        let pending = Arc::new(Mutex::new(BTreeMap::new()));
        let worker_pending = Arc::clone(&pending);
        let worker_cwd = cwd.clone();
        tokio::spawn(async move {
            while let Some(turn) = rx.recv().await {
                if turn.cancellation.is_cancelled() {
                    let _ = turn.status.send(TurnStatus {
                        label: "cancelled".to_owned(),
                        trace_headers: turn.trace_headers.clone(),
                    });
                    if let Ok(mut pending) = worker_pending.lock() {
                        pending.remove(&turn.turn_id);
                    }
                    let _ = turn.response.send(Ok(TurnResult {
                        response: PromptResponse::new(StopReason::Cancelled),
                        output: None,
                        trace_headers: turn.trace_headers,
                    }));
                    continue;
                }
                if let Ok(mut active) = worker_active.lock() {
                    *active = Some(turn.cancellation.clone());
                }
                let result = run_turn(
                    Arc::clone(&agent),
                    session_id.clone(),
                    epoch,
                    &turn,
                    worker_cwd.clone(),
                )
                .await;
                if let Ok(mut active) = worker_active.lock() {
                    *active = None;
                }
                if let Ok(mut pending) = worker_pending.lock() {
                    pending.remove(&turn.turn_id);
                }
                let result = match result {
                    Ok(result) => Ok(result),
                    Err(_error) if turn.cancellation.is_cancelled() => {
                        info!(turn_id = %turn.turn_id, "ACP turn cancelled");
                        Ok(TurnResult {
                            response: PromptResponse::new(StopReason::Cancelled),
                            output: None,
                            trace_headers: turn.trace_headers.clone(),
                        })
                    }
                    Err(error) => {
                        error!(turn_id = %turn.turn_id, error = %error, "ACP turn failed");
                        Err(error.to_string())
                    }
                };
                if matches!(
                    &result,
                    Ok(result) if result.response.stop_reason == StopReason::Cancelled
                ) {
                    let trace_headers = result
                        .as_ref()
                        .map(|result| result.trace_headers.clone())
                        .unwrap_or_else(|_| turn.trace_headers.clone());
                    let _ = turn.status.send(TurnStatus {
                        label: "cancelled".to_owned(),
                        trace_headers,
                    });
                }
                let _ = turn.response.send(result);
            }
        });
        Self {
            cwd,
            epoch,
            tx,
            active,
            pending,
            next_turn: Arc::new(AtomicU64::new(1)),
        }
    }

    fn enqueue(
        &self,
        prompt: String,
        trace_headers: TraceHeaders,
        status: mpsc::UnboundedSender<TurnStatus>,
    ) -> EnqueueResult {
        let sequence = self.next_turn.fetch_add(1, Ordering::Relaxed);
        let turn_id = format!("{}-{sequence}", self.epoch);
        let cancellation = CancellationToken::new();
        let (response, receiver) = oneshot::channel();
        if let Ok(mut pending) = self.pending.lock() {
            pending.insert(turn_id.clone(), cancellation.clone());
        }
        let send_result = self.tx.try_send(QueuedTurn {
            turn_id: turn_id.clone(),
            prompt,
            cancellation,
            trace_headers,
            status,
            response,
        });
        if let Err(error) = send_result {
            if let Ok(mut pending) = self.pending.lock() {
                pending.remove(&turn_id);
            }
            return Err(Box::new(error));
        }
        Ok((turn_id, receiver))
    }

    fn queue_depth(&self) -> usize {
        self.tx.max_capacity().saturating_sub(self.tx.capacity())
    }

    fn cancel_active(&self) {
        if let Ok(active) = self.active.lock()
            && let Some(token) = active.as_ref()
        {
            token.cancel();
        }
    }

    fn cancel_all(&self) {
        if let Ok(pending) = self.pending.lock() {
            for token in pending.values() {
                token.cancel();
            }
        }
    }
}

#[derive(Clone, Default)]
struct SessionRegistry(Arc<Mutex<BTreeMap<String, SessionState>>>);

impl SessionRegistry {
    /// Removes one ACP session and cancels its active and queued turns.
    ///
    /// Worktree state is intentionally managed independently so detaching an
    /// ACP session cannot remove a retained or otherwise dirty lane.
    #[tracing::instrument(
        name = "acp.session.detach",
        skip(self),
        fields(acp.session_id = %session_id, acp.detached = tracing::field::Empty)
    )]
    fn detach(&self, session_id: &str) -> Result<bool> {
        let session = self
            .0
            .lock()
            .map_err(|error| anyhow::anyhow!("ACP session registry is poisoned: {error}"))?
            .remove(session_id);
        let detached = session.is_some();
        if let Some(session) = session {
            session.cancel_all();
        }
        tracing::Span::current().record("acp.detached", detached);
        Ok(detached)
    }

    /// Cancels and removes every session after the stdio connection ends.
    #[tracing::instrument(
        name = "acp.sessions.detach_all",
        skip(self),
        fields(acp.detached_sessions = tracing::field::Empty)
    )]
    fn detach_all(&self) -> Result<usize> {
        let mut sessions = self
            .0
            .lock()
            .map_err(|error| anyhow::anyhow!("ACP session registry is poisoned: {error}"))?;
        let detached = sessions.len();
        for session in sessions.values() {
            session.cancel_all();
        }
        sessions.clear();
        tracing::Span::current().record("acp.detached_sessions", detached);
        Ok(detached)
    }
}

fn canonical_session_cwd(requested: &Path) -> Result<PathBuf> {
    let cwd = anyhow::Context::with_context(requested.canonicalize(), || {
        format!(
            "Cannot canonicalize ACP session cwd {}",
            requested.display()
        )
    })?;
    if !cwd.is_dir() {
        bail!("ACP session cwd is not a directory: {}", cwd.display());
    }
    Ok(cwd)
}

async fn run_turn(
    agent: Arc<HarnessAgent>,
    session_id: SessionId,
    epoch: u64,
    turn: &QueuedTurn,
    cwd: PathBuf,
) -> Result<TurnResult> {
    let dispatch = SwarmDispatch {
        run_id: "acp".to_owned(),
        node_id: session_id.to_string(),
        turn_id: turn.turn_id.clone(),
        job_id: uuid::Uuid::new_v4().to_string(),
        epoch,
        trace_headers: turn.trace_headers.clone(),
    };
    let parent = dispatch.trace_headers.extract();
    let tracer = global::tracer("learn-claude-code-rs-openai-local.acp");
    let span = tracer
        .span_builder("swarm.node.turn")
        .with_attributes([
            KeyValue::new("swarm.run_id", dispatch.run_id),
            KeyValue::new("swarm.node_id", dispatch.node_id.clone()),
            KeyValue::new("acp.session_id", session_id.to_string()),
            KeyValue::new("acp.turn_id", dispatch.turn_id.clone()),
            KeyValue::new("swarm.epoch", dispatch.epoch as i64),
            KeyValue::new("swarm.job_id", dispatch.job_id),
        ])
        .start_with_context(&tracer, &parent);
    let context = parent.with_span(span);
    let headers = TraceHeaders::inject(&context);
    let _ = turn.status.send(TurnStatus {
        label: "started".to_owned(),
        trace_headers: headers.clone(),
    });
    let turn_context = TurnContext { headers, cwd };
    let task = async {
        let heartbeat = turn.cancellation.child_token();
        let heartbeat_session = session_id.clone();
        let heartbeat_turn = turn.turn_id.clone();
        let heartbeat_cancel = heartbeat.clone();
        let heartbeat_task = tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(15));
            loop {
                tokio::select! {
                    _ = heartbeat_cancel.cancelled() => break,
                    _ = tick.tick() => tracing::info!(
                        session_id = %heartbeat_session,
                        turn_id = %heartbeat_turn,
                        "ACP turn heartbeat"
                    ),
                }
            }
        });
        let result = tokio::select! {
            _ = turn.cancellation.cancelled() => None,
            result = agent.run_prompt(&turn.prompt) => Some(result),
        };
        heartbeat.cancel();
        heartbeat_task.abort();
        match result {
            None => Ok(TurnResult {
                response: PromptResponse::new(StopReason::Cancelled),
                output: None,
                trace_headers: current_trace_headers().unwrap_or_default(),
            }),
            Some(Ok(answer)) => Ok(TurnResult {
                response: PromptResponse::new(StopReason::EndTurn),
                output: Some(answer),
                trace_headers: current_trace_headers().unwrap_or_default(),
            }),
            Some(Err(error)) => {
                record_node_error(&error, &session_id, &turn.turn_id, epoch);
                Err(error)
            }
        }
    };
    TURN_CONTEXT
        .scope(turn_context, task.with_context(context))
        .instrument(tracing::info_span!(
            "swarm.node.turn",
            session_id = %session_id,
            turn_id = %turn.turn_id,
            epoch
        ))
        .await
}

fn trace_meta(headers: Option<TraceHeaders>) -> agent_client_protocol::v1::schema::Meta {
    let mut meta = agent_client_protocol::v1::schema::Meta::new();
    if let Some(headers) = headers {
        if let Some(value) = headers.traceparent {
            meta.insert("traceparent".to_owned(), value.into());
        }
        if let Some(value) = headers.tracestate {
            meta.insert("tracestate".to_owned(), value.into());
        }
    }
    meta
}

fn record_node_error(error: &anyhow::Error, session_id: &SessionId, turn_id: &str, epoch: u64) {
    let tracer = global::tracer("learn-claude-code-rs-openai-local.acp");
    let mut span = tracer
        .span_builder("swarm.node.edge_error")
        .with_attributes([
            KeyValue::new("swarm.run_id", "acp"),
            KeyValue::new("swarm.node_id", session_id.to_string()),
            KeyValue::new("acp.session_id", session_id.to_string()),
            KeyValue::new("acp.turn_id", turn_id.to_owned()),
            KeyValue::new("swarm.epoch", epoch as i64),
            KeyValue::new("error.kind", "agent_execution"),
            KeyValue::new("error.retryable", false),
        ])
        .start_with_context(&tracer, &OtelContext::current());
    span.add_event(
        "swarm.node.edge_error",
        vec![KeyValue::new("error.message", error.to_string())],
    );
    span.set_status(Status::error(error.to_string()));
    global::meter("learn-claude-code-rs-openai-local.acp")
        .u64_counter("swarm.node.edge_errors")
        .build()
        .add(1, &[KeyValue::new("error.kind", "agent_execution")]);
    error!(error = %error, "ACP node produced an error edge artifact");
}

fn extract_prompt_text(blocks: &[ContentBlock]) -> String {
    blocks
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text(text) => Some(text.text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub async fn serve_stdio(agent: Arc<HarnessAgent>) -> agent_client_protocol::Result<()> {
    let sessions = SessionRegistry::default();
    let epoch = Arc::new(AtomicU64::new(1));
    let connection = Agent
        .v1()
        .name("learn-claude-code-rs-openai-local")
        .on_receive_request(
            async move |request: InitializeRequest, responder, _connection| {
                responder.respond(
                    InitializeResponse::new(request.protocol_version)
                        .agent_info(Implementation::new(
                            "learn-claude-code-rs-openai-local",
                            env!("CARGO_PKG_VERSION"),
                        ))
                        .agent_capabilities(AgentCapabilities::new()),
                )
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |_request: AuthenticateRequest, responder, _connection| {
                responder.respond(AuthenticateResponse::new())
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let sessions = sessions.clone();
                let agent = Arc::clone(&agent);
                let epoch = Arc::clone(&epoch);
                async move |request: NewSessionRequest, responder, _connection| {
                    let cwd = match canonical_session_cwd(&request.cwd) {
                        Ok(cwd) => cwd,
                        Err(error) => {
                            return responder.respond_with_result(Err(
                                AcpError::invalid_params().data(error.to_string()),
                            ));
                        }
                    };
                    let session_id = SessionId::new(uuid::Uuid::new_v4().to_string());
                    let session_epoch = epoch.fetch_add(1, Ordering::Relaxed);
                    let state = SessionState::new(
                        cwd,
                        Arc::clone(&agent),
                        session_id.clone(),
                        session_epoch,
                    );
                    if let Ok(mut sessions) = sessions.0.lock() {
                        sessions.insert(session_id.to_string(), state);
                    }
                    responder.respond(NewSessionResponse::new(session_id))
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let sessions = sessions.clone();
                async move |request: PromptRequest, responder, connection| {
                    let session_id = request.session_id.to_string();
                    let state = sessions
                        .0
                        .lock()
                        .ok()
                        .and_then(|sessions| sessions.get(&session_id).cloned());
                    let Some(state) = state else {
                        return responder.respond_with_result(Err(AcpError::invalid_params()));
                    };
                    let trace_headers = request
                        .meta
                        .as_ref()
                        .map(|meta| TraceHeaders {
                            traceparent: meta.get("traceparent").and_then(|v| v.as_str()).map(str::to_owned),
                            tracestate: meta.get("tracestate").and_then(|v| v.as_str()).map(str::to_owned),
                        })
                        .unwrap_or_default();
                    let prompt = extract_prompt_text(&request.prompt);
                    let (status_tx, mut status_rx) = mpsc::unbounded_channel();
                    let (turn_id, receiver) = match state.enqueue(prompt, trace_headers.clone(), status_tx.clone()) {
                        Ok(queued) => queued,
                        Err(error) => match *error {
                            mpsc::error::TrySendError::Full(_) => {
                                let _ = connection.send_notification(
                                    SessionNotification::new(
                                        request.session_id.clone(),
                                        SessionUpdate::AgentThoughtChunk(ContentChunk::new(
                                            ContentBlock::from(format!(
                                                "dropped turn: queue_depth={}",
                                                state.queue_depth()
                                            )),
                                        )),
                                    )
                                    .meta(trace_meta(Some(trace_headers))),
                                );
                                return responder.respond_with_result(Err(AcpError::new(-32004, "ACP session is busy; prompt queue is full")));
                            }
                            mpsc::error::TrySendError::Closed(_) => {
                                return responder.respond_with_result(Err(AcpError::internal_error()));
                            }
                        },
                    };
                    let _ = status_tx.send(TurnStatus {
                        label: format!("queued queue_depth={}", state.queue_depth()),
                        trace_headers: trace_headers.clone(),
                    });
                    let connection = connection.clone();
                    let update_connection = connection.clone();
                    connection.spawn(async move {
                        let mut receiver = receiver;
                        loop {
                            tokio::select! {
                                status = status_rx.recv() => {
                                    if let Some(status) = status {
                                        update_connection.send_notification(
                                            SessionNotification::new(
                                                request.session_id.clone(),
                                                SessionUpdate::AgentThoughtChunk(ContentChunk::new(
                                                    ContentBlock::from(format!(
                                                        "turn {turn_id}: {}",
                                                        status.label
                                                    )),
                                                )),
                                            )
                                            .meta(trace_meta(Some(status.trace_headers))),
                                        )?;
                                    }
                                }
                                result = &mut receiver => {
                                    return match result {
                                        Ok(Ok(result)) => {
                                            if let Some(output) = result.output {
                                                update_connection.send_notification(
                                                    SessionNotification::new(
                                                        request.session_id.clone(),
                                                        SessionUpdate::AgentMessageChunk(
                                                            ContentChunk::new(ContentBlock::from(output)),
                                                        ),
                                                    )
                                                    .meta(trace_meta(Some(result.trace_headers))),
                                                )?;
                                            }
                                            responder.respond(result.response)
                                        }
                                        Ok(Err(message)) => responder.respond_with_result(Err(
                                            AcpError::internal_error().data(message),
                                        )),
                                        Err(_) => responder.respond_with_result(Err(AcpError::internal_error())),
                                    }
                                }
                            }
                        }
                    })
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_notification(
            {
                let sessions = sessions.clone();
                async move |notification: CancelNotification, _connection| {
                    if let Ok(sessions) = sessions.0.lock()
                        && let Some(session) = sessions.get(&notification.session_id.to_string())
                    {
                        let flush = notification
                            .meta
                            .as_ref()
                            .and_then(|meta| meta.get("cancel_all"))
                            .and_then(serde_json::Value::as_bool)
                            .unwrap_or(false);
                        if flush {
                            session.cancel_all();
                        } else {
                            session.cancel_active();
                        }
                    }
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .on_receive_request(
            {
                let sessions = sessions.clone();
                async move |request: CloseSessionRequest, responder, _connection| {
                    let session_id = request.session_id.to_string();
                    match sessions.detach(&session_id) {
                        Ok(true) => responder.respond(CloseSessionResponse::new()),
                        Ok(false) => {
                            responder.respond_with_result(Err(AcpError::invalid_params()))
                        }
                        Err(error) => responder.respond_with_result(Err(
                            AcpError::internal_error().data(error.to_string()),
                        )),
                    }
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .connect_to(Stdio::new())
        .await;
    match (connection, sessions.detach_all()) {
        (Ok(connection), Ok(_)) => Ok(connection),
        (Err(error), _) => Err(error),
        (Ok(_), Err(error)) => Err(AcpError::internal_error().data(error.to_string())),
    }
}

pub fn configure_stdio_logging(verbose: bool) {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_max_level(if verbose {
            tracing::Level::DEBUG
        } else {
            tracing::Level::INFO
        })
        .try_init();
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        path::{Path, PathBuf},
        process::Command,
        sync::Arc,
        time::Duration,
    };

    use anyhow::Context;
    use async_openai::types::chat::{CreateChatCompletionRequest, CreateChatCompletionResponse};
    use opentelemetry::Value;
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    use super::*;
    use crate::{
        agent::ChatCompletionClient,
        context_window::ContextWindowProvider,
        permission::PermissionManager,
        tasks::{NaiveTaskSystem, TaskBackend, TaskCreateInput, TaskSystemConfig, TaskUpdateInput},
        teams::worktree::{WorktreeManager, WorktreeManagerConfig, WorktreeState},
        types::{AgentRonConfig, TodoState},
    };

    struct NoContextWindow;

    #[async_trait::async_trait]
    impl ContextWindowProvider for NoContextWindow {
        fn provider_name(&self) -> &'static str {
            "cross-cutting-test"
        }

        async fn context_window_tokens(&self, _model: &str) -> Result<Option<u64>> {
            Ok(None)
        }
    }

    struct BlockingChat {
        started: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl ChatCompletionClient for BlockingChat {
        async fn complete(
            &self,
            _request: CreateChatCompletionRequest,
        ) -> anyhow::Result<CreateChatCompletionResponse> {
            self.started.notify_one();
            std::future::pending().await
        }
    }

    struct FixedChat;

    #[async_trait::async_trait]
    impl ChatCompletionClient for FixedChat {
        async fn complete(
            &self,
            _request: CreateChatCompletionRequest,
        ) -> anyhow::Result<CreateChatCompletionResponse> {
            serde_json::from_value(serde_json::json!({
                "id": "acp-test",
                "object": "chat.completion",
                "created": 1,
                "model": "test",
                "choices": [{
                    "index": 0,
                    "message": {"role": "assistant", "content": "ACP turn complete"},
                    "finish_reason": "stop"
                }],
                "usage": {
                    "prompt_tokens": 1,
                    "completion_tokens": 1,
                    "total_tokens": 2
                }
            }))
            .context("failed to construct test chat response")
        }
    }

    fn test_agent(client: Arc<dyn ChatCompletionClient>) -> Arc<HarnessAgent> {
        let repository_root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let config = AgentRonConfig::load(repository_root.join("config/agent.ron")).unwrap();
        Arc::new(
            HarnessAgent::new_with_chat_client(
                config,
                Arc::new(std::sync::Mutex::new(TodoState::default())),
                Arc::new(NoContextWindow),
                client,
            )
            .unwrap(),
        )
    }

    fn git(root: &Path, args: &[&str]) {
        let output = Command::new("git")
            .arg("-C")
            .arg(root)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    async fn dirty_retained_worktree(root: &Path) -> (WorktreeManager, PathBuf) {
        fs::create_dir_all(root).unwrap();
        git(root, &["init", "-q"]);
        git(
            root,
            &["config", "user.email", "cross-cutting@example.invalid"],
        );
        git(root, &["config", "user.name", "Cross Cutting Test"]);
        fs::write(root.join("README.md"), "initial\n").unwrap();
        git(root, &["add", "README.md"]);
        git(
            root,
            &["-c", "commit.gpgsign=false", "commit", "-qm", "initial"],
        );

        let task_config = TaskSystemConfig {
            storage_dir: root.join("tasks"),
            ..TaskSystemConfig::default()
        };
        let tasks: Arc<dyn TaskBackend> = Arc::new(NaiveTaskSystem::open(&task_config).unwrap());
        let task = tasks
            .create_task(TaskCreateInput {
                subject: "ACP retained worktree".to_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        let claimed = tasks
            .claim_task(&task.id, "acp-worker", "builder", "test")
            .await
            .unwrap()
            .unwrap();
        let attempt = claimed.attempt_count.max(1);
        tasks
            .update_task(
                &task.id,
                TaskUpdateInput {
                    binding_epoch: Some(12),
                    binding_attempt: Some(attempt),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let lane_root = root.join(".lanes");
        let manager = WorktreeManager::new(
            WorktreeManagerConfig::new(&lane_root, root, false),
            tasks,
            Arc::new(crate::hooks::HookDispatcher::disabled()),
            Arc::new(std::sync::Mutex::new(
                PermissionManager::allow_all_for_tests(),
            )),
        )
        .unwrap();
        let lane = manager
            .create("acp-dirty", Some(&task.id), attempt)
            .await
            .unwrap();
        manager
            .enter("acp-dirty", &task.id, "acp-worker", attempt, 12)
            .await
            .unwrap();
        fs::write(lane.path.join("retained.txt"), "keep me\n").unwrap();
        assert!(
            manager
                .closeout(
                    "acp-dirty",
                    &task.id,
                    "acp-worker",
                    attempt,
                    12,
                    true,
                    false
                )
                .await
                .is_err()
        );
        assert_eq!(
            manager.status("acp-dirty").unwrap().unwrap().status,
            WorktreeState::DirtyRetained
        );
        (manager, lane.path)
    }

    #[test]
    fn trace_headers_round_trip_through_w3c_propagator() {
        let headers = TraceHeaders {
            traceparent: Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into()),
            tracestate: Some("vendor=value".into()),
        };
        let context = headers.extract();
        assert!(context.span().span_context().is_valid());
        let injected = TraceHeaders::inject(&context);
        assert_eq!(injected, headers);
    }

    #[test]
    fn stale_epochs_are_fenced() {
        assert!(epoch_is_current(7, 7));
        assert!(!epoch_is_current(8, 7));
    }

    #[test]
    fn error_artifacts_unlock_only_error_or_unguarded_edges() {
        let error = EdgeArtifact::Error {
            kind: "timeout".into(),
            retryable: true,
            message: "idle".into(),
        };
        assert!(edge_is_unlocked(EdgeCondition::OnError, &error));
        assert!(edge_is_unlocked(EdgeCondition::Unguarded, &error));
        assert!(!edge_is_unlocked(EdgeCondition::OnSuccess, &error));
    }

    #[test]
    fn session_queue_applies_backpressure_when_full() {
        let (tx, _rx) = mpsc::channel(MAX_QUEUED_TURNS);
        let token = CancellationToken::new();
        for index in 0..MAX_QUEUED_TURNS {
            let turn = QueuedTurn {
                turn_id: index.to_string(),
                prompt: "prompt".into(),
                cancellation: if index == 0 {
                    token.clone()
                } else {
                    CancellationToken::new()
                },
                trace_headers: TraceHeaders::default(),
                status: mpsc::unbounded_channel().0,
                response: oneshot::channel().0,
            };
            tx.try_send(turn).unwrap();
        }
        let overflow = QueuedTurn {
            turn_id: "overflow".into(),
            prompt: "busy".into(),
            cancellation: CancellationToken::new(),
            trace_headers: TraceHeaders::default(),
            status: mpsc::unbounded_channel().0,
            response: oneshot::channel().0,
        };
        assert!(matches!(
            tx.try_send(overflow),
            Err(mpsc::error::TrySendError::Full(_))
        ));
    }

    #[tokio::test]
    async fn otel_cross_cutting_acp_detach_cancels_turn_and_preserves_dirty_lane() {
        let directory = tempfile::tempdir().unwrap();
        let (worktrees, lane_path) = dirty_retained_worktree(directory.path()).await;

        let blocking_chat = Arc::new(BlockingChat {
            started: tokio::sync::Notify::new(),
        });
        let agent = test_agent(blocking_chat.clone());
        let session_id = SessionId::new("detach-session".to_owned());
        let cwd = directory.path().canonicalize().unwrap();
        let session = SessionState::new(cwd, agent, session_id.clone(), 12);
        let (status, _status_rx) = mpsc::unbounded_channel();
        let (_turn_id, response) = session
            .enqueue(
                "wait for detach".to_owned(),
                TraceHeaders::default(),
                status,
            )
            .unwrap();
        let registry = SessionRegistry::default();
        registry
            .0
            .lock()
            .unwrap()
            .insert(session_id.to_string(), session.clone());

        tokio::time::timeout(Duration::from_secs(3), blocking_chat.started.notified())
            .await
            .expect("ACP turn never reached the mock provider");
        assert!(registry.detach(&session_id.to_string()).unwrap());
        let turn = tokio::time::timeout(Duration::from_secs(3), response)
            .await
            .expect("detached ACP turn did not stop")
            .unwrap()
            .unwrap();
        assert_eq!(turn.response.stop_reason, StopReason::Cancelled);
        assert!(registry.0.lock().unwrap().is_empty());

        let retained = worktrees.status("acp-dirty").unwrap().unwrap();
        assert_eq!(retained.status, WorktreeState::DirtyRetained);
        assert!(lane_path.join("retained.txt").exists());
        assert_eq!(
            fs::read_to_string(lane_path.join("retained.txt")).unwrap(),
            "keep me\n"
        );
        drop(session);
    }

    #[tokio::test]
    async fn otel_cross_cutting_acp_turn_attributes_are_exported() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("acp-cross-cutting")));
        let agent = test_agent(Arc::new(FixedChat));
        let turn = QueuedTurn {
            turn_id: "19-1".to_owned(),
            prompt: "test ACP tracing".to_owned(),
            cancellation: CancellationToken::new(),
            trace_headers: TraceHeaders::default(),
            status: mpsc::unbounded_channel().0,
            response: oneshot::channel().0,
        };
        let result = run_turn(
            agent,
            SessionId::new("otel-session".to_owned()),
            19,
            &turn,
            std::env::current_dir().unwrap(),
        )
        .with_subscriber(subscriber)
        .await
        .unwrap();
        assert_eq!(result.output.as_deref(), Some("ACP turn complete"));

        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        provider.shutdown().unwrap();
        let turn_span = spans
            .iter()
            .find(|span| {
                span.name.as_ref() == "swarm.node.turn"
                    && span.attributes.iter().any(|attribute| {
                        attribute.key.as_str() == "turn_id"
                            && attribute.value == Value::String("19-1".into())
                    })
            })
            .expect("ACP turn span with the expected attributes");
        assert!(turn_span.attributes.iter().any(|attribute| {
            attribute.key.as_str() == "session_id"
                && attribute.value == Value::String("otel-session".into())
        }));
        assert!(
            turn_span.attributes.iter().any(|attribute| {
                attribute.key.as_str() == "epoch" && attribute.value == Value::String("19".into())
            }),
            "unexpected turn span attributes: {:?}",
            turn_span.attributes
        );
    }
}
