//! REST API handlers.

use crate::ratelimit::{RateLimitConfig, RateLimiter};
use crate::state::AppState;
use axum::body::Body;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use prx_voice_adapter::factory;
use prx_voice_audit::record::{
    AuditAction, AuditRecord, AuditResult as AuditOutcome, PrincipalType,
};
use prx_voice_audit::store::AuditQuery;
use prx_voice_event::bus::EventBus;
use prx_voice_session::config::SessionConfig;
use prx_voice_session::orchestrator::SessionOrchestrator;
use prx_voice_types::ids::{ConnId, SessionId, TenantId};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::Instant;
use tokio::sync::Mutex;
use tokio::time::{interval, Duration};
use tracing::{error, warn, info};
use uuid::Uuid;

use crate::connection::ConnectionMeta;
use crate::conversation::{ConversationHistory, TurnOutcome};
use prx_voice_state::transition::SessionState;

static RATE_LIMITER: LazyLock<RateLimiter> = LazyLock::new(|| {
    RateLimiter::new(RateLimitConfig {
        max_requests: 300,
        window: std::time::Duration::from_secs(60),
    })
});

/// Unified API response envelope.
#[derive(Debug, Serialize)]
pub struct ApiResponse<T: Serialize> {
    pub request_id: String,
    pub timestamp: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ApiError>,
}

#[derive(Debug, Serialize)]
pub struct ApiError {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

fn success_response<T: Serialize>(data: T) -> Json<ApiResponse<T>> {
    Json(ApiResponse {
        request_id: Uuid::new_v4().to_string(),
        timestamp: chrono::Utc::now().to_rfc3339(),
        data: Some(data),
        error: None,
    })
}

fn error_response(status: StatusCode, code: &str, message: &str) -> impl IntoResponse {
    (
        status,
        Json(ApiResponse::<()> {
            request_id: Uuid::new_v4().to_string(),
            timestamp: chrono::Utc::now().to_rfc3339(),
            data: None,
            error: Some(ApiError {
                code: code.into(),
                message: message.into(),
                retryable: false,
            }),
        }),
    )
}

/// Axum middleware that enforces per-tenant rate limiting and appends
/// `X-RateLimit-Limit`, `X-RateLimit-Remaining`, and `Retry-After` headers.
async fn rate_limit_middleware(request: axum::http::Request<Body>, next: Next) -> Response<Body> {
    // Skip rate limiting for health and WebSocket endpoints
    let path = request.uri().path();
    if path.starts_with("/api/v1/health") || path.ends_with("/stream") || path.ends_with("/events")
    {
        return next.run(request).await;
    }

    // Use tenant header or fall back to "anonymous"
    let key = request
        .headers()
        .get("x-tenant-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("anonymous")
        .to_string();

    let info = RATE_LIMITER.check(&key);

    if !info.allowed {
        let body = serde_json::json!({
            "error": {
                "code": "RATE_LIMIT_EXCEEDED",
                "message": "Too many requests",
                "retryable": true
            }
        })
        .to_string();

        let mut response = (StatusCode::TOO_MANY_REQUESTS, body).into_response();
        let headers = response.headers_mut();
        if let Ok(v) = HeaderValue::from_str(&info.limit.to_string()) {
            headers.insert("X-RateLimit-Limit", v);
        }
        if let Ok(v) = HeaderValue::from_str("0") {
            headers.insert("X-RateLimit-Remaining", v);
        }
        if let Ok(v) = HeaderValue::from_str(&info.reset_after_sec.to_string()) {
            headers.insert("Retry-After", v);
        }
        return response;
    }

    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    if let Ok(v) = HeaderValue::from_str(&info.limit.to_string()) {
        headers.insert("X-RateLimit-Limit", v);
    }
    if let Ok(v) = HeaderValue::from_str(&info.remaining.to_string()) {
        headers.insert("X-RateLimit-Remaining", v);
    }
    response
}

/// Build the API router.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/api/v1/sessions", get(list_sessions).post(create_session))
        .route("/api/v1/sessions/{session_id}", get(get_session))
        .route(
            "/api/v1/sessions/{session_id}/turns",
            get(list_turns).post(execute_turn),
        )
        .route("/api/v1/metrics", get(get_metrics))
        .route("/api/v1/sessions/{session_id}/close", post(close_session))
        .route(
            "/api/v1/sessions/{session_id}/interrupt",
            post(interrupt_session),
        )
        .route("/api/v1/sessions/{session_id}/pause", post(pause_session))
        .route("/api/v1/sessions/{session_id}/resume", post(resume_session))
        .route("/api/v1/sessions/{session_id}/events", get(events_ws))
        .route(
            "/api/v1/sessions/{session_id}/stream",
            get(session_stream_ws),
        )
        .route("/api/v1/stream", get(unified_stream_ws))
        .route("/api/v1/audit", get(list_audit))
        .route("/api/v1/billing/summary", get(billing_summary))
        .route("/api/v1/health", get(health))
        .route("/api/v1/health/live", get(health_live))
        .route("/api/v1/health/ready", get(health_ready))
        .layer(middleware::from_fn(rate_limit_middleware))
        .with_state(state)
}

// --- Request / Response types ---

#[derive(Debug, Deserialize)]
pub struct CreateSessionRequest {
    #[serde(default)]
    pub channel: Option<String>,
    #[serde(default)]
    pub language: Option<String>,
    /// ASR providers (first = primary, rest = fallback). Default: ["mock"]
    #[serde(default)]
    pub asr_providers: Option<Vec<String>>,
    /// Agent providers. Default: ["mock"]
    #[serde(default)]
    pub agent_providers: Option<Vec<String>>,
    /// TTS providers. Default: ["mock"]
    #[serde(default)]
    pub tts_providers: Option<Vec<String>>,
}

#[derive(Debug, Serialize)]
pub struct SessionInfo {
    pub session_id: String,
    pub state: String,
    pub channel: String,
    pub language: String,
    pub current_turn_id: u32,
}

#[derive(Debug, Deserialize)]
pub struct CloseSessionRequest {
    #[serde(default = "default_close_reason")]
    pub reason: String,
}

fn default_close_reason() -> String {
    "normal_clearing".into()
}

#[derive(Debug, Deserialize)]
pub struct ListSessionsQuery {
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub cursor: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct SessionListResponse {
    pub items: Vec<SessionInfo>,
    pub pagination: PaginationInfo,
}

#[derive(Debug, Serialize)]
pub struct PaginationInfo {
    pub has_more: bool,
    pub total_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ExecuteTurnRequest {
    /// Optional text to simulate user speech (mock ASR will use its default if not provided).
    #[serde(default)]
    pub text: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct TurnResult {
    pub session_id: String,
    pub turn_id: u32,
    pub state: String,
    pub user_transcript: String,
    pub agent_response: String,
}

// --- Handlers ---

async fn create_session(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
    Json(req): Json<CreateSessionRequest>,
) -> impl IntoResponse {
    // Check idempotency key — if a session was already created with this key, return 409 Conflict.
    let idempotency_key = headers
        .get("x-idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(String::from);

    if let Some(ref key) = idempotency_key {
        let store = state.idempotency.read();
        if let Some(existing_session_id) = store.get(key) {
            return error_response(
                StatusCode::CONFLICT,
                "IDEMPOTENT_REQUEST_DUPLICATE",
                &format!("Session already created with id {existing_session_id}"),
            )
            .into_response();
        }
    }

    let mut config = SessionConfig::default();
    if let Some(channel) = req.channel {
        config.channel = channel;
    }
    if let Some(language) = req.language {
        config.language = language;
    }

    let default_providers = vec!["mock".to_string()];
    let asr_providers = req
        .asr_providers
        .unwrap_or_else(|| default_providers.clone());
    let agent_providers = req
        .agent_providers
        .unwrap_or_else(|| default_providers.clone());
    let tts_providers = req.tts_providers.unwrap_or(default_providers);

    let asr = factory::create_asr_with_fallback(&asr_providers);
    let agent = factory::create_agent_with_fallback(&agent_providers);
    let tts = factory::create_tts_with_fallback(&tts_providers);

    let mut orch = SessionOrchestrator::new(
        TenantId::new(),
        config.clone(),
        asr,
        agent,
        tts,
        state.event_bus.clone(),
        Arc::clone(&state.metrics),
    );

    let session_id = orch.session_id();

    if let Err(e) = orch.start().await {
        error!(%session_id, error = %e, "failed to start session");
        return error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "SESSION_CREATE_FAILED",
            &e.to_string(),
        )
        .into_response();
    }

    let info = SessionInfo {
        session_id: session_id.to_string(),
        state: orch.state().to_string(),
        channel: config.channel,
        language: config.language,
        current_turn_id: orch.current_turn().as_u32(),
    };

    state
        .sessions
        .write()
        .insert(session_id, Arc::new(Mutex::new(orch)));

    // Store idempotency key mapping so duplicate requests are detected.
    if let Some(key) = idempotency_key {
        state
            .idempotency
            .write()
            .insert(key, info.session_id.clone());
    }

    state.audit.append(AuditRecord::new(
        "api",
        PrincipalType::System,
        AuditAction::SessionCreated,
        "session",
        &info.session_id,
        AuditOutcome::Success,
    ));

    (StatusCode::CREATED, success_response(info)).into_response()
}

async fn get_session(
    State(state): State<AppState>,
    Path(session_id_str): Path<String>,
) -> impl IntoResponse {
    let session_id = match parse_session_id(&session_id_str) {
        Some(id) => id,
        None => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "INVALID_PARAMETER",
                "Invalid session_id format",
            )
            .into_response();
        }
    };

    let orch_arc = {
        let sessions = state.sessions.read();
        match sessions.get(&session_id) {
            Some(arc) => Arc::clone(arc),
            None => {
                return error_response(
                    StatusCode::NOT_FOUND,
                    "SESSION_NOT_FOUND",
                    "Session does not exist",
                )
                .into_response();
            }
        }
    };

    let orch = orch_arc.lock().await;
    let info = SessionInfo {
        session_id: orch.session_id().to_string(),
        state: orch.state().to_string(),
        channel: "web_console".into(),
        language: "en-US".into(),
        current_turn_id: orch.current_turn().as_u32(),
    };

    success_response(info).into_response()
}

async fn close_session(
    State(state): State<AppState>,
    Path(session_id_str): Path<String>,
    Json(req): Json<CloseSessionRequest>,
) -> impl IntoResponse {
    let session_id = match parse_session_id(&session_id_str) {
        Some(id) => id,
        None => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "INVALID_PARAMETER",
                "Invalid session_id format",
            )
            .into_response();
        }
    };

    let orch_arc = {
        let sessions = state.sessions.read();
        match sessions.get(&session_id) {
            Some(arc) => Arc::clone(arc),
            None => {
                return error_response(
                    StatusCode::NOT_FOUND,
                    "SESSION_NOT_FOUND",
                    "Session does not exist",
                )
                .into_response();
            }
        }
    };

    let mut orch = orch_arc.lock().await;
    if let Err(e) = orch.close(&req.reason).await {
        return error_response(StatusCode::CONFLICT, "SESSION_CLOSE_FAILED", &e.to_string())
            .into_response();
    }

    let info = SessionInfo {
        session_id: orch.session_id().to_string(),
        state: orch.state().to_string(),
        channel: "web_console".into(),
        language: "en-US".into(),
        current_turn_id: orch.current_turn().as_u32(),
    };

    state.audit.append(
        AuditRecord::new(
            "api",
            PrincipalType::System,
            AuditAction::SessionClosed,
            "session",
            &info.session_id,
            AuditOutcome::Success,
        )
        .with_reason(&req.reason),
    );

    success_response(info).into_response()
}

async fn interrupt_session(
    State(state): State<AppState>,
    Path(session_id_str): Path<String>,
) -> impl IntoResponse {
    let session_id = match parse_session_id(&session_id_str) {
        Some(id) => id,
        None => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "INVALID_PARAMETER",
                "Invalid session_id format",
            )
            .into_response();
        }
    };

    let orch_arc = {
        let sessions = state.sessions.read();
        match sessions.get(&session_id) {
            Some(arc) => Arc::clone(arc),
            None => {
                return error_response(
                    StatusCode::NOT_FOUND,
                    "SESSION_NOT_FOUND",
                    "Session does not exist",
                )
                .into_response();
            }
        }
    };

    let mut orch = orch_arc.lock().await;
    if let Err(e) = orch.interrupt().await {
        return error_response(StatusCode::CONFLICT, "INTERRUPT_FAILED", &e.to_string())
            .into_response();
    }

    let info = SessionInfo {
        session_id: orch.session_id().to_string(),
        state: orch.state().to_string(),
        channel: "web_console".into(),
        language: "en-US".into(),
        current_turn_id: orch.current_turn().as_u32(),
    };

    success_response(info).into_response()
}

async fn pause_session(
    State(state): State<AppState>,
    Path(session_id_str): Path<String>,
) -> impl IntoResponse {
    let session_id = match parse_session_id(&session_id_str) {
        Some(id) => id,
        None => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "INVALID_PARAMETER",
                "Invalid session_id format",
            )
            .into_response();
        }
    };

    let orch_arc = {
        let sessions = state.sessions.read();
        match sessions.get(&session_id) {
            Some(arc) => Arc::clone(arc),
            None => {
                return error_response(
                    StatusCode::NOT_FOUND,
                    "SESSION_NOT_FOUND",
                    "Session does not exist",
                )
                .into_response();
            }
        }
    };

    let mut orch = orch_arc.lock().await;
    if let Err(e) = orch.pause().await {
        return error_response(StatusCode::CONFLICT, "PAUSE_FAILED", &e.to_string())
            .into_response();
    }

    let info = SessionInfo {
        session_id: orch.session_id().to_string(),
        state: orch.state().to_string(),
        channel: "web_console".into(),
        language: "en-US".into(),
        current_turn_id: orch.current_turn().as_u32(),
    };

    state.audit.append(
        AuditRecord::new(
            "api",
            PrincipalType::System,
            AuditAction::SessionPaused,
            "session",
            &info.session_id,
            AuditOutcome::Success,
        )
        .with_reason("paused"),
    );

    success_response(info).into_response()
}

async fn resume_session(
    State(state): State<AppState>,
    Path(session_id_str): Path<String>,
) -> impl IntoResponse {
    let session_id = match parse_session_id(&session_id_str) {
        Some(id) => id,
        None => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "INVALID_PARAMETER",
                "Invalid session_id format",
            )
            .into_response();
        }
    };

    let orch_arc = {
        let sessions = state.sessions.read();
        match sessions.get(&session_id) {
            Some(arc) => Arc::clone(arc),
            None => {
                return error_response(
                    StatusCode::NOT_FOUND,
                    "SESSION_NOT_FOUND",
                    "Session does not exist",
                )
                .into_response();
            }
        }
    };

    let mut orch = orch_arc.lock().await;
    if let Err(e) = orch.resume().await {
        return error_response(StatusCode::CONFLICT, "RESUME_FAILED", &e.to_string())
            .into_response();
    }

    let info = SessionInfo {
        session_id: orch.session_id().to_string(),
        state: orch.state().to_string(),
        channel: "web_console".into(),
        language: "en-US".into(),
        current_turn_id: orch.current_turn().as_u32(),
    };

    state.audit.append(
        AuditRecord::new(
            "api",
            PrincipalType::System,
            AuditAction::SessionResumed,
            "session",
            &info.session_id,
            AuditOutcome::Success,
        )
        .with_reason("resumed"),
    );

    success_response(info).into_response()
}

async fn events_ws(
    State(state): State<AppState>,
    Path(session_id_str): Path<String>,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    let session_id = match parse_session_id(&session_id_str) {
        Some(id) => id,
        None => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "INVALID_PARAMETER",
                "Invalid session_id format",
            )
            .into_response();
        }
    };

    // Verify session exists
    {
        let sessions = state.sessions.read();
        if !sessions.contains_key(&session_id) {
            return error_response(
                StatusCode::NOT_FOUND,
                "SESSION_NOT_FOUND",
                "Session does not exist",
            )
            .into_response();
        }
    }

    let event_bus = state.event_bus.clone();
    ws.on_upgrade(move |socket| handle_event_stream(socket, event_bus, session_id))
        .into_response()
}

async fn handle_event_stream(mut socket: WebSocket, event_bus: EventBus, session_id: SessionId) {
    let mut subscriber = event_bus.subscribe();
    let mut heartbeat = interval(Duration::from_secs(15));
    let mut last_seq: u64 = 0;

    loop {
        tokio::select! {
            event = subscriber.recv() => {
                match event {
                    Some(evt) if evt.prx_session_id == session_id => {
                        last_seq = evt.prx_seq;
                        let msg = serde_json::json!({
                            "type": "event",
                            "seq": evt.prx_seq,
                            "event": evt,
                        });
                        if let Ok(text) = serde_json::to_string(&msg) {
                            if socket.send(Message::Text(text.into())).await.is_err() {
                                break;
                            }
                        }
                    }
                    Some(_) => continue,
                    None => break,
                }
            }
            _ = heartbeat.tick() => {
                let hb = serde_json::json!({
                    "type": "heartbeat",
                    "ts": chrono::Utc::now().to_rfc3339(),
                    "last_seq": last_seq,
                });
                if let Ok(text) = serde_json::to_string(&hb) {
                    if socket.send(Message::Text(text.into())).await.is_err() {
                        break;
                    }
                }
            }
            msg = socket.recv() => {
                match msg {
                    Some(Ok(Message::Close(_))) | None => break,
                    _ => {}
                }
            }
        }
    }

    // Socket is dropped here, which closes the connection.
}

/// Full-duplex WebSocket for real-time voice:
/// - Client sends: Binary(PCM audio frames) + Text(JSON commands like {"type":"end_turn"})
/// - Server sends: Binary(PCM audio from TTS) + Text(JSON events/transcript/response)
async fn session_stream_ws(
    State(state): State<AppState>,
    Path(session_id_str): Path<String>,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    let session_id = match parse_session_id(&session_id_str) {
        Some(id) => id,
        None => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "INVALID_PARAMETER",
                "Invalid session_id",
            )
            .into_response();
        }
    };

    let orch_arc = {
        let sessions = state.sessions.read();
        match sessions.get(&session_id) {
            Some(arc) => Arc::clone(arc),
            None => {
                return error_response(
                    StatusCode::NOT_FOUND,
                    "SESSION_NOT_FOUND",
                    "Session does not exist",
                )
                .into_response();
            }
        }
    };

    let event_bus = state.event_bus.clone();

    ws.on_upgrade(move |socket| handle_realtime_stream(socket, orch_arc, event_bus, session_id))
        .into_response()
}

async fn handle_realtime_stream(
    socket: WebSocket,
    orch: Arc<Mutex<SessionOrchestrator>>,
    event_bus: EventBus,
    session_id: SessionId,
) {
    let (ws_sink, mut ws_stream) = socket.split();
    let mut event_sub = event_bus.subscribe();

    // Shared sink so both the event-forwarding task and the main loop can send
    let sink = Arc::new(tokio::sync::Mutex::new(ws_sink));
    let sink_events = sink.clone();

    // Task 1: Forward events to client as JSON text messages
    let event_task = tokio::spawn(async move {
        let mut heartbeat = interval(Duration::from_secs(10));
        loop {
            tokio::select! {
                event = event_sub.recv() => {
                    match event {
                        Some(evt) if evt.prx_session_id == session_id => {
                            let msg = serde_json::json!({
                                "type": "event",
                                "seq": evt.prx_seq,
                                "event_type": evt.event_type,
                                "data": evt.data,
                                "timestamp": evt.time.to_rfc3339(),
                            });
                            if let Ok(text) = serde_json::to_string(&msg) {
                                let mut s = sink_events.lock().await;
                                if s.send(Message::Text(text.into())).await.is_err() {
                                    break;
                                }
                            }
                        }
                        Some(_) => continue,
                        None => break,
                    }
                }
                _ = heartbeat.tick() => {
                    let hb = serde_json::json!({"type": "heartbeat"});
                    if let Ok(text) = serde_json::to_string(&hb) {
                        let mut s = sink_events.lock().await;
                        if s.send(Message::Text(text.into())).await.is_err() {
                            break;
                        }
                    }
                }
            }
        }
    });

    // Task 2: Receive from client (audio binary + text commands)
    let sink_main = sink.clone();
    let orch_clone = orch.clone();
    let mut audio_buffer: Vec<u8> = Vec::new();
    let http_client = reqwest::Client::new();
    // Translate mode: user speaks Chinese, AI replies in English
    let translate_mode = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // Clone voice mode
    let clone_mode = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let clone_speaker = Arc::new(parking_lot::Mutex::new(String::new()));
    // Conversation history and running turn of this session; both live as long as this handler.
    let history: SharedHistory = Arc::new(parking_lot::Mutex::new(ConversationHistory::new()));
    let mut active_turn: Option<ActiveTurn> = None;

    // Pre-init ASR engine once for this stream
    use prx_voice_adapter::local::engine::{AsrAudioInput, AsrEngineConfig, HttpAsrEngine, LocalAsrEngine};
    let mut asr_engine = HttpAsrEngine::new(&crate::local_services::LocalServices::get().asr_url);
    {
        let config = AsrEngineConfig {
            engine: "http".into(),
            model_path: None,
            language: "zh-CN".into(),
            sample_rate: 16000,
            streaming: true,
        };
        if let Err(e) = asr_engine.init(&config).await {
            tracing::warn!(error = %e, "HTTP ASR engine init failed — start python3 models/asr_server.py");
        }
    }

    while let Some(msg_result) = ws_stream.next().await {
        match msg_result {
            Ok(Message::Text(text)) => {
                // JSON command from client
                if let Ok(cmd) = serde_json::from_str::<serde_json::Value>(&text) {
                    let cmd_type = cmd.get("type").and_then(|v| v.as_str()).unwrap_or("");
                    match cmd_type {
                        "set_translate" => {
                            let enabled = cmd.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false);
                            translate_mode.store(enabled, std::sync::atomic::Ordering::Relaxed);
                            ws_send_json(&sink_main, serde_json::json!({
                                "type": "status",
                                "status": if enabled { "translate_on" } else { "translate_off" },
                            })).await;
                        }
                        "set_clone" => {
                            let enabled = cmd.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false);
                            clone_mode.store(enabled, std::sync::atomic::Ordering::Relaxed);
                            if let Some(spk) = cmd.get("speaker").and_then(|v| v.as_str()) {
                                *clone_speaker.lock() = spk.to_string();
                            }
                            ws_send_json(&sink_main, serde_json::json!({
                                "type": "status",
                                "status": if enabled { "clone_on" } else { "clone_off" },
                            })).await;
                        }
                        "text" => {
                            let user_text = cmd
                                .get("text")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            if user_text.is_empty() {
                                continue;
                            }
                            let is_translate = translate_mode.load(std::sync::atomic::Ordering::Relaxed);
                            let is_clone = clone_mode.load(std::sync::atomic::Ordering::Relaxed);
                            let spk = clone_speaker.lock().clone();
                            start_turn(&mut active_turn, TurnJob {
                                sink: sink_main.clone(), orch: orch_clone.clone(),
                                http: http_client.clone(), history: history.clone(),
                                user_text, translate: is_translate,
                                clone_speaker: if is_clone { Some(spk) } else { None },
                                sid_prefix: None,
                            }).await;
                        }
                        "audio_start" => {
                            audio_buffer.clear();
                            let msg = serde_json::json!({"type": "status", "status": "recording"});
                            if let Ok(text) = serde_json::to_string(&msg) {
                                let mut s = sink_main.lock().await;
                                let _ = s.send(Message::Text(text.into())).await;
                            }
                        }
                        "audio_end" => {
                            // Process accumulated audio
                            let audio = std::mem::take(&mut audio_buffer);
                            if audio.is_empty() {
                                let msg = serde_json::json!({"type": "error", "message": "No audio received"});
                                if let Ok(text) = serde_json::to_string(&msg) {
                                    let mut s = sink_main.lock().await;
                                    let _ = s.send(Message::Text(text.into())).await;
                                }
                                continue;
                            }
                            {
                                let msg = serde_json::json!({"type": "status", "status": "thinking"});
                                if let Ok(text) = serde_json::to_string(&msg) {
                                    let mut s = sink_main.lock().await;
                                    let _ = s.send(Message::Text(text.into())).await;
                                }
                            }
                            // ASR: recognize audio via HTTP ASR server
                            let pcm: Vec<i16> = audio
                                .chunks_exact(2)
                                .map(|c| i16::from_le_bytes([c[0], c[1]]))
                                .collect();
                            let input = AsrAudioInput {
                                pcm_data: pcm,
                                sample_rate: 16000,
                            };
                            let _ = asr_engine.process_audio(&input);
                            let asr_text = asr_engine
                                .finalize_async()
                                .await
                                .ok()
                                .flatten()
                                .map(|r| r.text)
                                .unwrap_or_default();
                            asr_engine.reset();

                            if asr_text.trim().is_empty() || asr_text == "(no speech recognized)" {
                                let msg = serde_json::json!({"type": "no_speech"});
                                if let Ok(text) = serde_json::to_string(&msg) {
                                    let mut s = sink_main.lock().await;
                                    let _ = s.send(Message::Text(text.into())).await;
                                }
                                let msg = serde_json::json!({"type": "status", "status": "listening"});
                                if let Ok(text) = serde_json::to_string(&msg) {
                                    let mut s = sink_main.lock().await;
                                    let _ = s.send(Message::Text(text.into())).await;
                                }
                                continue;
                            }
                            // Send ASR transcript to client
                            {
                                let msg = serde_json::json!({"type": "transcript", "text": &asr_text});
                                if let Ok(text) = serde_json::to_string(&msg) {
                                    let mut s = sink_main.lock().await;
                                    let _ = s.send(Message::Text(text.into())).await;
                                }
                            }
                            // Streaming pipeline: Agent → sentence TTS → audio
                            let is_translate = translate_mode.load(std::sync::atomic::Ordering::Relaxed);
                            let is_clone = clone_mode.load(std::sync::atomic::Ordering::Relaxed);
                            let spk = clone_speaker.lock().clone();
                            start_turn(&mut active_turn, TurnJob {
                                sink: sink_main.clone(), orch: orch_clone.clone(),
                                http: http_client.clone(), history: history.clone(),
                                user_text: asr_text, translate: is_translate,
                                clone_speaker: if is_clone { Some(spk) } else { None },
                                sid_prefix: None,
                            }).await;
                        }
                        "interrupt" => {
                            if interrupt_turn(&mut active_turn, &orch_clone).await {
                                ws_send_json(&sink_main, serde_json::json!({
                                    "type": "status", "status": "interrupted"
                                })).await;
                            }
                        }
                        "close" => {
                            if let Some(turn) = active_turn.take() {
                                turn.stop().await;
                            }
                            let mut o = orch_clone.lock().await;
                            let _ = o.close("user_requested").await;
                            let msg = serde_json::json!({"type": "status", "status": "closed"});
                            if let Ok(text) = serde_json::to_string(&msg) {
                                let mut s = sink_main.lock().await;
                                let _ = s.send(Message::Text(text.into())).await;
                            }
                            break;
                        }
                        _ => {}
                    }
                }
            }
            Ok(Message::Binary(audio_data)) => {
                // Accumulate audio PCM from microphone
                if audio_buffer.len() < 10 * 1024 * 1024 {
                    audio_buffer.extend_from_slice(&audio_data);
                }
            }
            Ok(Message::Close(_)) => break,
            Err(_) => break,
            _ => {}
        }
    }

    if let Some(turn) = active_turn.take() {
        turn.stop().await;
    }
    event_task.abort();
    let mut s = sink.lock().await;
    let _ = s.close().await;
}

/// Send a WS text message helper.
async fn ws_send_json(
    sink: &Arc<tokio::sync::Mutex<futures_util::stream::SplitSink<WebSocket, Message>>>,
    value: serde_json::Value,
) {
    if let Ok(text) = serde_json::to_string(&value) {
        let mut s = sink.lock().await;
        let _ = s.send(Message::Text(text.into())).await;
    }
}

/// Shared handle to the conversation history of one session.
type SharedHistory = Arc<parking_lot::Mutex<ConversationHistory>>;

/// A streaming turn running in its own task, so the message loop stays responsive
/// to `interrupt` while the reply is generated and spoken.
struct ActiveTurn {
    cancel: tokio_util::sync::CancellationToken,
    handle: tokio::task::JoinHandle<()>,
}

impl ActiveTurn {
    fn is_running(&self) -> bool {
        !self.handle.is_finished()
    }

    /// Cancel the turn and wait until it has recorded its outcome.
    async fn stop(self) {
        self.cancel.cancel();
        let _ = self.handle.await;
    }
}

/// Everything a spawned turn needs, owned.
struct TurnJob {
    sink: Arc<tokio::sync::Mutex<futures_util::stream::SplitSink<WebSocket, Message>>>,
    orch: Arc<tokio::sync::Mutex<SessionOrchestrator>>,
    http: reqwest::Client,
    history: SharedHistory,
    user_text: String,
    translate: bool,
    clone_speaker: Option<String>,
    sid_prefix: Option<String>,
}

/// Start a turn as a task. A turn that is still running in `slot` is cancelled first
/// (new user input barges in) and finishes recording before the new one starts.
async fn start_turn(slot: &mut Option<ActiveTurn>, job: TurnJob) {
    if let Some(prev) = slot.take() {
        prev.stop().await;
    }
    let cancel = tokio_util::sync::CancellationToken::new();
    let token = cancel.clone();
    let handle = tokio::spawn(async move {
        streaming_turn_inner(
            &job.sink, &job.orch, &job.http, &job.history, &token,
            job.user_text, job.translate, job.clone_speaker, job.sid_prefix,
        )
        .await;
    });
    *slot = Some(ActiveTurn { cancel, handle });
}

/// Handle an `interrupt` command: cancel a running streaming turn, or (when the
/// orchestrator is thinking or speaking) interrupt it. With nothing to interrupt this is
/// a no-op, so the state machine never sees an interrupt it would reject.
/// Returns true when something was interrupted.
async fn interrupt_turn(
    slot: &mut Option<ActiveTurn>,
    orch: &Arc<tokio::sync::Mutex<SessionOrchestrator>>,
) -> bool {
    let mut interrupted = false;
    if let Some(turn) = slot.take() {
        if turn.is_running() {
            interrupted = true;
        }
        turn.stop().await;
    }
    let mut o = orch.lock().await;
    if matches!(o.state(), SessionState::Thinking | SessionState::Speaking) {
        let _ = o.interrupt().await;
        interrupted = true;
    }
    if !interrupted {
        tracing::debug!(state = ?o.state(), "interrupt ignored: nothing to interrupt");
    }
    interrupted
}

/// Inner implementation with optional binary-frame session ID prefix.
///
/// When `sid_prefix` is `Some`, every TTS binary frame is prefixed with the
/// 36-byte UUID hex so the client can route audio to the correct session.
/// Legacy per-session WebSocket callers pass `None` (no prefix needed).
///
/// The outcome is recorded in `history` (assistant branch only): completed replies in
/// full, interrupted replies as far as they were produced, failed turns not at all.
/// Translate-mode exchanges are never recorded.
#[allow(clippy::too_many_arguments)]
async fn streaming_turn_inner(
    sink: &Arc<tokio::sync::Mutex<futures_util::stream::SplitSink<WebSocket, Message>>>,
    orch: &Arc<tokio::sync::Mutex<SessionOrchestrator>>,
    http: &reqwest::Client,
    history: &SharedHistory,
    cancel: &tokio_util::sync::CancellationToken,
    user_text: String,
    translate: bool,
    clone_speaker: Option<String>,
    sid_prefix: Option<String>,
) {
    // Phase 1: Update orchestrator state (Listening → … → Thinking)
    {
        let mut o = orch.lock().await;
        if let Err(e) = o.execute_turn_with_text(None, Some(user_text.clone())).await {
            ws_send_json(sink, serde_json::json!({"type": "error", "message": e.to_string()})).await;
            return;
        }
    }

    ws_send_json(sink, serde_json::json!({"type": "status", "status": "thinking"})).await;

    // Phase 2 + 3: LLM request, token streaming, sentence-level TTS. Cancellation drops
    // the future; `full_response` keeps what was produced up to that point.
    let messages = {
        let h = history.lock();
        crate::llm_stream::turn_messages(translate, &h, &user_text)
    };
    let mut full_response = String::new();
    let mut tts_started = false;
    let outcome = tokio::select! {
        biased;
        _ = cancel.cancelled() => TurnOutcome::Interrupted,
        r = run_llm_turn(
            sink, http, &messages, translate, &clone_speaker, &sid_prefix,
            &mut full_response, &mut tts_started,
        ) => r,
    };

    if !translate {
        history.lock().record(outcome, &user_text, &full_response);
    }

    match outcome {
        TurnOutcome::Completed => {
            ws_send_json(sink, serde_json::json!({
                "type": "response",
                "user_text": &user_text,
                "agent_text": &full_response,
            })).await;
            ws_send_json(sink, serde_json::json!({"type": "tts_end"})).await;
        }
        TurnOutcome::Interrupted => {
            // The `interrupt` handler reports the "interrupted" status to the client.
            if tts_started {
                ws_send_json(sink, serde_json::json!({"type": "tts_end"})).await;
            }
        }
        TurnOutcome::Failed => {}
    }
}

/// Call the LLM and stream the reply to the client, speaking it sentence by sentence.
/// Errors are reported to the client here; the returned outcome is `Failed` for them.
#[allow(clippy::too_many_arguments)]
async fn run_llm_turn(
    sink: &Arc<tokio::sync::Mutex<futures_util::stream::SplitSink<WebSocket, Message>>>,
    http: &reqwest::Client,
    messages: &[crate::conversation::ChatMessage],
    translate: bool,
    clone_speaker: &Option<String>,
    sid_prefix: &Option<String>,
    full_response: &mut String,
    tts_started: &mut bool,
) -> TurnOutcome {
    let services = crate::local_services::LocalServices::get();
    let body = crate::llm_stream::build_request_body_with_messages(&services.llm_model, messages);
    let url = crate::llm_stream::chat_completions_url(&services.llm_base_url);
    let mut request = http.post(&url).json(&body);
    if let Some(key) = &services.llm_api_key {
        request = request.bearer_auth(key);
    }

    let response = match request.send().await {
        Ok(r) if r.status().is_success() => r,
        Ok(r) => {
            let status = r.status();
            tracing::warn!(%status, %url, "LLM server returned an error status");
            ws_send_json(sink, serde_json::json!({"type": "error", "message": crate::llm_stream::http_error_message(status)})).await;
            return TurnOutcome::Failed;
        }
        Err(e) => {
            tracing::warn!(error = %e, %url, "LLM server unreachable");
            ws_send_json(sink, serde_json::json!({"type": "error", "message": crate::llm_stream::unreachable_message(&e)})).await;
            return TurnOutcome::Failed;
        }
    };

    // Signal TTS start
    ws_send_json(sink, serde_json::json!({"type": "tts_start", "sample_rate": 16000})).await;
    *tts_started = true;

    let mut stream = response.bytes_stream();
    let mut parser = crate::llm_stream::SseParser::new();
    let mut sentence_buf = String::new();
    let mut done = false;

    while !done {
        // On end of stream or a read error, flush the last unterminated line and stop.
        let (events, last) = match stream.next().await {
            Some(Ok(chunk)) => (parser.push(&chunk), false),
            Some(Err(_)) | None => (parser.finish().into_iter().collect(), true),
        };
        done = last;
        for event in events {
            match event {
                crate::llm_stream::SseEvent::Content(content) => {
                    full_response.push_str(&content);
                    sentence_buf.push_str(&content);

                    // Send token to client for real-time text display
                    ws_send_json(sink, serde_json::json!({
                        "type": "token",
                        "token": &content,
                        "cumulative": &*full_response,
                    })).await;

                    // Check for sentence boundary to trigger TTS
                    if has_sentence_boundary(&sentence_buf) {
                        let sentence = std::mem::take(&mut sentence_buf);
                        tts_and_stream(sink, http, &sentence, translate, clone_speaker, sid_prefix).await;
                    }
                }
                crate::llm_stream::SseEvent::Done => {
                    done = true;
                    break;
                }
            }
        }
    }

    // TTS any remaining text
    if !sentence_buf.is_empty() {
        tts_and_stream(sink, http, &sentence_buf, translate, clone_speaker, sid_prefix).await;
    }
    TurnOutcome::Completed
}

/// Check if buffer contains a sentence boundary (Chinese/English punctuation).
fn has_sentence_boundary(text: &str) -> bool {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return false;
    }
    let last_char = trimmed.chars().last().unwrap_or(' ');
    matches!(last_char, '。' | '！' | '？' | '；' | '\n' | '.' | '!' | '?' | ';')
}

/// Call HTTP TTS server and stream PCM16 audio back to WebSocket client.
/// Routes to: clone server (:8768) if speaker set, EN TTS (:8767) if translate, else ZH TTS (:8766).
///
/// When `sid_prefix` is `Some`, each binary frame is prefixed with the 36-byte
/// UUID hex so the unified-stream client can demux audio by session.
async fn tts_and_stream(
    sink: &Arc<tokio::sync::Mutex<futures_util::stream::SplitSink<WebSocket, Message>>>,
    http: &reqwest::Client,
    text: &str,
    translate: bool,
    clone_speaker: &Option<String>,
    sid_prefix: &Option<String>,
) {
    // Route to appropriate TTS server
    let use_clone = clone_speaker.as_ref().is_some_and(|s| !s.is_empty());

    let services = crate::local_services::LocalServices::get();
    let (tts_url, body) = if use_clone {
        let url = services.tts_clone_url.clone();
        let lang = if translate { "en" } else { "zh" };
        (url, serde_json::json!({"text": text, "speed": 1.0, "speaker": clone_speaker, "lang": lang}))
    } else if translate {
        let url = services.tts_en_url.clone();
        (url, serde_json::json!({"text": text, "speed": 1.0}))
    } else {
        let url = services.tts_url.clone();
        (url, serde_json::json!({"text": text, "speed": 1.0}))
    };

    let resp = match http
        .post(format!("{tts_url}/tts"))
        .json(&body)
        .timeout(Duration::from_secs(15))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => r,
        Ok(r) => {
            tracing::warn!(status = %r.status(), "TTS server error");
            return;
        }
        Err(e) => {
            tracing::warn!(error = %e, "TTS server unreachable");
            return;
        }
    };

    // Send audio as binary WebSocket frames in ~200ms chunks
    let audio_bytes = match resp.bytes().await {
        Ok(b) => b,
        Err(_) => return,
    };

    let chunk_bytes = 16000 * 2 / 5; // 200ms at 16kHz, 16-bit = 6400 bytes
    for chunk in audio_bytes.chunks(chunk_bytes) {
        let frame = if let Some(prefix) = sid_prefix {
            // Prepend 36-byte UUID hex so client can route by session.
            let mut buf = Vec::with_capacity(prefix.len() + chunk.len());
            buf.extend_from_slice(prefix.as_bytes());
            buf.extend_from_slice(chunk);
            buf
        } else {
            chunk.to_vec()
        };
        let mut s = sink.lock().await;
        if s.send(Message::Binary(frame.into())).await.is_err() {
            break;
        }
    }
}

async fn list_sessions(
    State(state): State<AppState>,
    axum::extract::Query(query): axum::extract::Query<ListSessionsQuery>,
) -> impl IntoResponse {
    let limit = query.limit.unwrap_or(20).min(100);

    let (arcs, total) = {
        let sessions = state.sessions.read();
        let total = sessions.len();
        let arcs: Vec<_> = sessions.values().take(limit).cloned().collect();
        (arcs, total)
    };

    let mut items = Vec::new();
    for orch_arc in arcs {
        let orch = orch_arc.lock().await;
        items.push(SessionInfo {
            session_id: orch.session_id().to_string(),
            state: orch.state().to_string(),
            channel: "web_console".into(),
            language: "en-US".into(),
            current_turn_id: orch.current_turn().as_u32(),
        });
    }

    success_response(SessionListResponse {
        items,
        pagination: PaginationInfo {
            has_more: total > limit,
            total_count: total,
            cursor: None,
        },
    })
    .into_response()
}

async fn list_turns(
    State(state): State<AppState>,
    Path(session_id_str): Path<String>,
) -> impl IntoResponse {
    let session_id = match parse_session_id(&session_id_str) {
        Some(id) => id,
        None => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "INVALID_PARAMETER",
                "Invalid session_id",
            )
            .into_response();
        }
    };

    let orch_arc = {
        let sessions = state.sessions.read();
        sessions.get(&session_id).cloned()
    };

    let Some(orch_arc) = orch_arc else {
        return error_response(
            StatusCode::NOT_FOUND,
            "SESSION_NOT_FOUND",
            "Session does not exist",
        )
        .into_response();
    };

    let orch = orch_arc.lock().await;
    let current_turn = orch.current_turn().as_u32();

    // Return basic turn info (full turn history not tracked in Phase 3)
    let turns: Vec<serde_json::Value> = (1..current_turn)
        .map(|i| {
            serde_json::json!({
                "turn_id": i,
                "session_id": orch.session_id().to_string(),
                "status": "completed",
            })
        })
        .collect();

    success_response(serde_json::json!({
        "items": turns,
        "pagination": {
            "has_more": false,
            "total_count": turns.len(),
        }
    }))
    .into_response()
}

/// Execute a turn: simulate user speech → ASR → Agent → TTS → playback.
/// Uses mock adapters locally — no third-party services needed.
async fn execute_turn(
    State(state): State<AppState>,
    Path(session_id_str): Path<String>,
    Json(req): Json<ExecuteTurnRequest>,
) -> impl IntoResponse {
    let session_id = match parse_session_id(&session_id_str) {
        Some(id) => id,
        None => {
            return error_response(
                StatusCode::BAD_REQUEST,
                "INVALID_PARAMETER",
                "Invalid session_id",
            )
            .into_response();
        }
    };

    let orch_arc = {
        let sessions = state.sessions.read();
        match sessions.get(&session_id) {
            Some(arc) => Arc::clone(arc),
            None => {
                return error_response(
                    StatusCode::NOT_FOUND,
                    "SESSION_NOT_FOUND",
                    "Session does not exist",
                )
                .into_response();
            }
        }
    };

    let mut orch = orch_arc.lock().await;

    let user_text = req.text.clone().unwrap_or_default();

    // If text provided, pass it directly to Agent (skip ASR).
    // If no text, run ASR pipeline with dummy audio.
    let result = if !user_text.is_empty() {
        orch.execute_turn_with_text(None, Some(user_text.clone()))
            .await
    } else {
        orch.execute_turn(Some(vec![0u8; 320])).await
    };

    match result {
        Ok(response_text) => {
            let info = TurnResult {
                session_id: orch.session_id().to_string(),
                turn_id: orch.current_turn().as_u32() - 1,
                state: orch.state().to_string(),
                user_transcript: user_text,
                agent_response: response_text,
            };
            success_response(info).into_response()
        }
        Err(e) => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "TURN_EXECUTION_FAILED",
            &e.to_string(),
        )
        .into_response(),
    }
}

async fn get_metrics(State(state): State<AppState>) -> impl IntoResponse {
    let snapshot = state.metrics.snapshot();
    let mut lines = Vec::new();

    // Counters
    for (name, value) in &snapshot.counters {
        lines.push(format!("# TYPE {name} counter"));
        lines.push(format!("{name} {value}"));
    }

    // Gauges
    for (name, value) in &snapshot.gauges {
        lines.push(format!("# TYPE {name} gauge"));
        lines.push(format!("{name} {value}"));
    }

    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        lines.join("\n"),
    )
}

async fn list_audit(State(state): State<AppState>) -> impl IntoResponse {
    let records = state.audit.query(&AuditQuery {
        limit: Some(50),
        ..Default::default()
    });
    let items: Vec<serde_json::Value> = records
        .iter()
        .map(|r| {
            serde_json::json!({
                "audit_id": r.audit_id,
                "timestamp": r.timestamp.to_rfc3339(),
                "action": r.action,
                "target_type": r.target_type,
                "target_id": r.target_id,
                "result": r.result,
                "reason": r.reason,
            })
        })
        .collect();
    success_response(serde_json::json!({ "items": items, "total": items.len() })).into_response()
}

async fn billing_summary(State(state): State<AppState>) -> impl IntoResponse {
    success_response(serde_json::json!({
        "total_entries": state.billing.count(),
        "note": "Use tenant-specific endpoints for detailed billing"
    }))
    .into_response()
}

async fn health() -> impl IntoResponse {
    Json(serde_json::json!({
        "status": "healthy",
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

async fn health_live() -> StatusCode {
    StatusCode::OK
}

async fn health_ready() -> StatusCode {
    StatusCode::OK
}

// ---------------------------------------------------------------------------
// Unified persistent WebSocket: /api/v1/stream
// ---------------------------------------------------------------------------

/// WebSocket upgrade handler for the unified persistent connection.
async fn unified_stream_ws(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    let tenant_id = headers
        .get("x-tenant-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| {
            let uuid = Uuid::parse_str(s.strip_prefix("tenant-").unwrap_or(s)).ok()?;
            Some(TenantId::from_uuid(uuid))
        })
        .unwrap_or_else(TenantId::new);

    let client_id = headers
        .get("x-client-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();

    // If no client_id provided, generate one (no dedup).
    let client_id = if client_id.is_empty() {
        Uuid::new_v4().to_string()
    } else {
        client_id
    };

    ws.on_upgrade(move |socket| {
        handle_unified_stream(socket, state, tenant_id, client_id)
    })
    .into_response()
}

/// Per-session state held by the unified stream handler.
struct SessionStreamState {
    audio_buffer: Vec<u8>,
    translate_mode: bool,
    clone_mode: bool,
    clone_speaker: String,
    /// Conversation history of this session; dropped together with the session state.
    history: SharedHistory,
    /// Streaming turn currently running for this session, if any.
    active_turn: Option<ActiveTurn>,
}

/// Main handler for the unified persistent WebSocket connection.
async fn handle_unified_stream(
    socket: WebSocket,
    state: AppState,
    tenant_id: TenantId,
    client_id: String,
) {
    let (ws_sink, mut ws_stream) = socket.split();
    let sink = Arc::new(tokio::sync::Mutex::new(ws_sink));

    let conn_id = ConnId::new();
    let cancel = tokio_util::sync::CancellationToken::new();

    // Register connection with the manager.
    let meta = ConnectionMeta {
        conn_id,
        tenant_id,
        client_id: client_id.clone(),
        active_sessions: std::collections::HashSet::new(),
        last_client_activity: Instant::now(),
        created_at: Instant::now(),
        cancel: cancel.clone(),
    };

    if let Some(evicted) = state.conn_mgr.register(meta) {
        info!(%conn_id, %evicted, "evicted old connection for client {client_id}");
    }

    // Send connected message.
    ws_send_json(&sink, serde_json::json!({
        "type": "connected",
        "conn_id": conn_id.to_string(),
        "heartbeat_interval_ms": 10000,
        "server_time": chrono::Utc::now().to_rfc3339(),
    }))
    .await;

    // Per-session local state (audio buffers, mode flags).
    let session_states: Arc<tokio::sync::Mutex<HashMap<SessionId, SessionStreamState>>> =
        Arc::new(tokio::sync::Mutex::new(HashMap::new()));

    let http_client = reqwest::Client::new();

    // Pre-init ASR engine once for this connection.
    use prx_voice_adapter::local::engine::{AsrEngineConfig, HttpAsrEngine, LocalAsrEngine};
    let asr_engine = Arc::new(tokio::sync::Mutex::new(HttpAsrEngine::new(
        &crate::local_services::LocalServices::get().asr_url,
    )));
    {
        let config = AsrEngineConfig {
            engine: "http".into(),
            model_path: None,
            language: "zh-CN".into(),
            sample_rate: 16000,
            streaming: true,
        };
        let mut eng = asr_engine.lock().await;
        if let Err(e) = eng.init(&config).await {
            warn!(error = %e, "HTTP ASR engine init failed");
        }
    }

    // Task: forward events + server-side heartbeat ping.
    let event_task = {
        let sink = sink.clone();
        let conn_mgr = Arc::clone(&state.conn_mgr);
        let cancel = cancel.clone();
        let mut event_sub = state.event_bus.subscribe();
        tokio::spawn(async move {
            let mut server_ping = interval(Duration::from_secs(10));
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    event = event_sub.recv() => {
                        match event {
                            Some(evt) => {
                                let sessions = conn_mgr.active_sessions(&conn_id);
                                if sessions.contains(&evt.prx_session_id) {
                                    ws_send_json(&sink, serde_json::json!({
                                        "type": "event",
                                        "sid": evt.prx_session_id.to_string(),
                                        "seq": evt.prx_seq,
                                        "event_type": evt.event_type,
                                        "data": evt.data,
                                        "timestamp": evt.time.to_rfc3339(),
                                    })).await;
                                }
                            }
                            None => break,
                        }
                    }
                    _ = server_ping.tick() => {
                        ws_send_json(&sink, serde_json::json!({
                            "type": "ping",
                            "ts": chrono::Utc::now().to_rfc3339(),
                        })).await;
                    }
                }
            }
        })
    };

    // Main loop: process client messages.
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            msg_opt = ws_stream.next() => {
                let msg_result = match msg_opt {
                    Some(r) => r,
                    None => break,
                };
                match msg_result {
                    Ok(Message::Text(text)) => {
                        // Any message from client proves liveness.
                        state.conn_mgr.record_client_activity(&conn_id);

                        let cmd: serde_json::Value = match serde_json::from_str(&text) {
                            Ok(v) => v,
                            Err(_) => continue,
                        };
                        let cmd_type = cmd.get("type").and_then(|v| v.as_str()).unwrap_or("");

                        match cmd_type {
                            "ping" => {
                                ws_send_json(&sink, serde_json::json!({
                                    "type": "pong",
                                    "ts": chrono::Utc::now().to_rfc3339(),
                                })).await;
                            }
                            "pong" => {
                                // Client responded to our ping — already recorded activity above.
                            }
                            "create_session" => {
                                handle_stream_create_session(
                                    &cmd, &state, &conn_id, tenant_id, &sink,
                                    &session_states,
                                ).await;
                            }
                            "close_session" => {
                                handle_stream_close_session(
                                    &cmd, &state, &conn_id, &sink, &session_states,
                                ).await;
                                // DO NOT break — connection stays open.
                            }
                            "audio_start" => {
                                if let Some(sid) = parse_sid_from_cmd(&cmd) {
                                    let mut states = session_states.lock().await;
                                    if let Some(ss) = states.get_mut(&sid) {
                                        ss.audio_buffer.clear();
                                        ws_send_json(&sink, serde_json::json!({
                                            "type": "status", "sid": sid.to_string(),
                                            "status": "recording"
                                        })).await;
                                    }
                                }
                            }
                            "audio_end" => {
                                if let Some(sid) = parse_sid_from_cmd(&cmd) {
                                    handle_stream_audio_end(
                                        sid, &state, &sink, &session_states,
                                        &asr_engine, &http_client,
                                    ).await;
                                }
                            }
                            "text" => {
                                if let Some(sid) = parse_sid_from_cmd(&cmd) {
                                    let user_text = cmd.get("text")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("")
                                        .to_string();
                                    if user_text.is_empty() { continue; }

                                    let (translate, clone_spk, history) = {
                                        let states = session_states.lock().await;
                                        if let Some(ss) = states.get(&sid) {
                                            (ss.translate_mode,
                                             if ss.clone_mode { Some(ss.clone_speaker.clone()) } else { None },
                                             ss.history.clone())
                                        } else {
                                            continue;
                                        }
                                    };

                                    let orch_arc = {
                                        let sessions = state.sessions.read();
                                        sessions.get(&sid).cloned()
                                    };
                                    if let Some(orch_arc) = orch_arc {
                                        spawn_session_turn(&session_states, sid, TurnJob {
                                            sink: sink.clone(), orch: orch_arc,
                                            http: http_client.clone(), history,
                                            user_text, translate, clone_speaker: clone_spk,
                                            sid_prefix: Some(sid.as_uuid().to_string()),
                                        }).await;
                                    }
                                }
                            }
                            "interrupt" => {
                                if let Some(sid) = parse_sid_from_cmd(&cmd) {
                                    let orch_arc = {
                                        let sessions = state.sessions.read();
                                        sessions.get(&sid).cloned()
                                    };
                                    if let Some(orch_arc) = orch_arc {
                                        let turn = {
                                            let mut states = session_states.lock().await;
                                            states.get_mut(&sid).and_then(|ss| ss.active_turn.take())
                                        };
                                        let mut slot = turn;
                                        if interrupt_turn(&mut slot, &orch_arc).await {
                                            ws_send_json(&sink, serde_json::json!({
                                                "type": "status", "sid": sid.to_string(),
                                                "status": "interrupted"
                                            })).await;
                                        }
                                    }
                                }
                            }
                            "set_translate" => {
                                if let Some(sid) = parse_sid_from_cmd(&cmd) {
                                    let enabled = cmd.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false);
                                    let mut states = session_states.lock().await;
                                    if let Some(ss) = states.get_mut(&sid) {
                                        ss.translate_mode = enabled;
                                    }
                                    ws_send_json(&sink, serde_json::json!({
                                        "type": "status", "sid": sid.to_string(),
                                        "status": if enabled { "translate_on" } else { "translate_off" }
                                    })).await;
                                }
                            }
                            "set_clone" => {
                                if let Some(sid) = parse_sid_from_cmd(&cmd) {
                                    let enabled = cmd.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false);
                                    let speaker = cmd.get("speaker").and_then(|v| v.as_str()).unwrap_or("").to_string();
                                    let mut states = session_states.lock().await;
                                    if let Some(ss) = states.get_mut(&sid) {
                                        ss.clone_mode = enabled;
                                        if !speaker.is_empty() {
                                            ss.clone_speaker = speaker;
                                        }
                                    }
                                    ws_send_json(&sink, serde_json::json!({
                                        "type": "status", "sid": sid.to_string(),
                                        "status": if enabled { "clone_on" } else { "clone_off" }
                                    })).await;
                                }
                            }
                            _ => {}
                        }
                    }
                    Ok(Message::Binary(data)) => {
                        // Binary frame: [36-byte UUID hex][PCM16 audio data]
                        state.conn_mgr.record_client_activity(&conn_id);

                        if data.len() < 36 { continue; }
                        let sid_hex = match std::str::from_utf8(&data[..36]) {
                            Ok(s) => s,
                            Err(_) => continue,
                        };
                        if let Some(sid) = parse_session_id_from_uuid_hex(sid_hex) {
                            let audio = &data[36..];
                            let mut states = session_states.lock().await;
                            if let Some(ss) = states.get_mut(&sid) {
                                if ss.audio_buffer.len() + audio.len() < 10 * 1024 * 1024 {
                                    ss.audio_buffer.extend_from_slice(audio);
                                }
                            }
                        }
                    }
                    Ok(Message::Close(_)) | Err(_) => break,
                    _ => {}
                }
            }
        }
    }

    // Cleanup: cancel running turns and background tasks, unregister connection.
    let running: Vec<ActiveTurn> = {
        let mut states = session_states.lock().await;
        states.values_mut().filter_map(|ss| ss.active_turn.take()).collect()
    };
    for turn in running {
        turn.stop().await;
    }
    event_task.abort();
    let orphaned = state.conn_mgr.remove_connection(&conn_id);
    for sid in orphaned {
        let orch_arc = { state.sessions.read().get(&sid).cloned() };
        if let Some(orch_arc) = orch_arc {
            let mut orch = orch_arc.lock().await;
            let _ = orch.close("connection_closed").await;
        }
        state.sessions.write().remove(&sid);
    }
    let mut s = sink.lock().await;
    let _ = s.close().await;
}

/// Handle `create_session` command on the unified stream.
async fn handle_stream_create_session(
    cmd: &serde_json::Value,
    state: &AppState,
    conn_id: &ConnId,
    tenant_id: TenantId,
    sink: &Arc<tokio::sync::Mutex<futures_util::stream::SplitSink<WebSocket, Message>>>,
    session_states: &Arc<tokio::sync::Mutex<HashMap<SessionId, SessionStreamState>>>,
) {
    let req_id = cmd.get("req_id").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let channel = cmd.get("channel").and_then(|v| v.as_str()).unwrap_or("app_sdk").to_string();
    let language = cmd.get("language").and_then(|v| v.as_str()).unwrap_or("zh-CN").to_string();

    let default_providers = vec!["mock".to_string()];
    let asr_providers: Vec<String> = cmd
        .get("asr_providers")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or_else(|| default_providers.clone());
    let agent_providers: Vec<String> = cmd
        .get("agent_providers")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or_else(|| default_providers.clone());
    let tts_providers: Vec<String> = cmd
        .get("tts_providers")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or(default_providers);

    let asr = factory::create_asr_with_fallback(&asr_providers);
    let agent = factory::create_agent_with_fallback(&agent_providers);
    let tts = factory::create_tts_with_fallback(&tts_providers);

    let mut config = SessionConfig::default();
    config.channel = channel;
    config.language = language.clone();

    let mut orch = SessionOrchestrator::new(
        tenant_id,
        config,
        asr,
        agent,
        tts,
        state.event_bus.clone(),
        Arc::clone(&state.metrics),
    );
    let session_id = orch.session_id();

    if let Err(e) = orch.start().await {
        error!(%session_id, error = %e, "failed to start session on unified stream");
        ws_send_json(sink, serde_json::json!({
            "type": "session_error",
            "req_id": req_id,
            "code": "SESSION_CREATE_FAILED",
            "message": e.to_string(),
            "recoverable": false,
        })).await;
        return;
    }

    let info_state = orch.state().to_string();
    state
        .sessions
        .write()
        .insert(session_id, Arc::new(Mutex::new(orch)));
    state.conn_mgr.bind_session(conn_id, session_id);

    // Initialize per-session stream state.
    session_states.lock().await.insert(session_id, SessionStreamState {
        audio_buffer: Vec::new(),
        translate_mode: false,
        clone_mode: false,
        clone_speaker: String::new(),
        history: Arc::new(parking_lot::Mutex::new(ConversationHistory::new())),
        active_turn: None,
    });

    state.audit.append(AuditRecord::new(
        "api",
        PrincipalType::System,
        AuditAction::SessionCreated,
        "session",
        &session_id.to_string(),
        AuditOutcome::Success,
    ));

    ws_send_json(sink, serde_json::json!({
        "type": "session_created",
        "req_id": req_id,
        "sid": session_id.to_string(),
        "state": info_state,
    })).await;
}

/// Handle `close_session` command on the unified stream.
async fn handle_stream_close_session(
    cmd: &serde_json::Value,
    state: &AppState,
    _conn_id: &ConnId,
    sink: &Arc<tokio::sync::Mutex<futures_util::stream::SplitSink<WebSocket, Message>>>,
    session_states: &Arc<tokio::sync::Mutex<HashMap<SessionId, SessionStreamState>>>,
) {
    let Some(sid) = parse_sid_from_cmd(cmd) else { return };
    let reason = cmd.get("reason").and_then(|v| v.as_str()).unwrap_or("user_ended");

    // Stop a running turn first; it still holds the orchestrator while it works.
    let running = {
        let mut states = session_states.lock().await;
        states.get_mut(&sid).and_then(|ss| ss.active_turn.take())
    };
    if let Some(turn) = running {
        turn.stop().await;
    }

    let orch_arc = { state.sessions.read().get(&sid).cloned() };
    if let Some(orch_arc) = orch_arc {
        let mut orch = orch_arc.lock().await;
        let _ = orch.close(reason).await;
    }

    state.sessions.write().remove(&sid);
    state.conn_mgr.unbind_session(&sid);
    session_states.lock().await.remove(&sid);

    ws_send_json(sink, serde_json::json!({
        "type": "session_closed",
        "sid": sid.to_string(),
        "reason": reason,
    })).await;
}

/// Handle `audio_end` on the unified stream — ASR + streaming turn.
async fn handle_stream_audio_end(
    sid: SessionId,
    state: &AppState,
    sink: &Arc<tokio::sync::Mutex<futures_util::stream::SplitSink<WebSocket, Message>>>,
    session_states: &Arc<tokio::sync::Mutex<HashMap<SessionId, SessionStreamState>>>,
    asr_engine: &Arc<tokio::sync::Mutex<prx_voice_adapter::local::engine::HttpAsrEngine>>,
    http_client: &reqwest::Client,
) {
    use prx_voice_adapter::local::engine::{AsrAudioInput, LocalAsrEngine};

    let (audio, translate, clone_spk, history) = {
        let mut states = session_states.lock().await;
        let Some(ss) = states.get_mut(&sid) else { return };
        let audio = std::mem::take(&mut ss.audio_buffer);
        (audio, ss.translate_mode, if ss.clone_mode { Some(ss.clone_speaker.clone()) } else { None },
         ss.history.clone())
    };

    if audio.is_empty() {
        ws_send_json(sink, serde_json::json!({
            "type": "error", "sid": sid.to_string(), "message": "No audio received"
        })).await;
        return;
    }

    ws_send_json(sink, serde_json::json!({
        "type": "status", "sid": sid.to_string(), "status": "thinking"
    })).await;

    // ASR
    let pcm: Vec<i16> = audio
        .chunks_exact(2)
        .map(|c| i16::from_le_bytes([c[0], c[1]]))
        .collect();
    let input = AsrAudioInput {
        pcm_data: pcm,
        sample_rate: 16000,
    };

    let asr_text = {
        let mut eng = asr_engine.lock().await;
        let _ = eng.process_audio(&input);
        let text = eng
            .finalize_async()
            .await
            .ok()
            .flatten()
            .map(|r| r.text)
            .unwrap_or_default();
        eng.reset();
        text
    };

    if asr_text.trim().is_empty() || asr_text == "(no speech recognized)" {
        ws_send_json(sink, serde_json::json!({"type": "no_speech", "sid": sid.to_string()})).await;
        ws_send_json(sink, serde_json::json!({
            "type": "status", "sid": sid.to_string(), "status": "listening"
        })).await;
        return;
    }

    ws_send_json(sink, serde_json::json!({
        "type": "transcript", "sid": sid.to_string(), "text": &asr_text
    })).await;

    let orch_arc = {
        let sessions = state.sessions.read();
        sessions.get(&sid).cloned()
    };
    if let Some(orch_arc) = orch_arc {
        spawn_session_turn(session_states, sid, TurnJob {
            sink: sink.clone(), orch: orch_arc, http: http_client.clone(), history,
            user_text: asr_text, translate, clone_speaker: clone_spk,
            sid_prefix: Some(sid.as_uuid().to_string()),
        }).await;
    }
}

/// Start a turn for a session of the unified stream and keep its handle in the session
/// state. A turn still running for that session is cancelled first.
async fn spawn_session_turn(
    session_states: &Arc<tokio::sync::Mutex<HashMap<SessionId, SessionStreamState>>>,
    sid: SessionId,
    job: TurnJob,
) {
    let mut slot = {
        let mut states = session_states.lock().await;
        match states.get_mut(&sid) {
            Some(ss) => ss.active_turn.take(),
            None => return,
        }
    };
    start_turn(&mut slot, job).await;
    let mut states = session_states.lock().await;
    match states.get_mut(&sid) {
        Some(ss) => ss.active_turn = slot,
        // The session was closed while the turn was starting.
        None => {
            drop(states);
            if let Some(turn) = slot {
                turn.stop().await;
            }
        }
    }
}

/// Parse a SessionId from the "sid" field of a JSON command.
fn parse_sid_from_cmd(cmd: &serde_json::Value) -> Option<SessionId> {
    let sid_str = cmd.get("sid").and_then(|v| v.as_str())?;
    parse_session_id(sid_str)
}

/// Parse a SessionId from a raw UUID hex string (no prefix).
fn parse_session_id_from_uuid_hex(hex: &str) -> Option<SessionId> {
    let uuid = Uuid::parse_str(hex).ok()?;
    Some(SessionId::from_uuid(uuid))
}

/// Parse session ID from the prefixed string format "sess-{uuid}".
fn parse_session_id(s: &str) -> Option<SessionId> {
    // Support both "sess-{uuid}" and raw "{uuid}" formats.
    let uuid_str = s.strip_prefix("sess-").unwrap_or(s);
    let uuid = Uuid::parse_str(uuid_str).ok()?;
    Some(SessionId::from_uuid(uuid))
}
