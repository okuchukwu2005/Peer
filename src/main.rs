use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse},
    routing::{get, post},
    Json, Router,
};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, RwLock};
use uuid::Uuid;

type Tx = mpsc::UnboundedSender<Message>;

const JOIN_ALERT_COOLDOWN: Duration = Duration::from_secs(120);
const RUN_ALERT_COOLDOWN: Duration = Duration::from_secs(300);

#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum RoomMode {
    Open,
    Code,
    Locked,
}

impl Default for RoomMode {
    fn default() -> Self {
        RoomMode::Open
    }
}

#[derive(Clone, Serialize, Deserialize, Debug)]
struct PeerInfo {
    id: String,
    username: String,
}

#[derive(Default)]
struct RoomState {
    peers: HashMap<String, (String, Tx)>,
    tutor_id: Option<String>,
    driver_id: Option<String>,
    code: String,
    language: String,
    strokes: Vec<serde_json::Value>,
    last_output: Option<serde_json::Value>,
    mode: RoomMode,
    room_code: Option<String>,
    alert_cooldowns: HashMap<String, Instant>,
}

impl RoomState {
    fn peer_list(&self) -> Vec<PeerInfo> {
        self.peers
            .iter()
            .map(|(id, (username, _))| PeerInfo {
                id: id.clone(),
                username: username.clone(),
            })
            .collect()
    }

    fn admin_snapshot(&self) -> AdminStateResponse {
        AdminStateResponse {
            mode: self.mode,
            room_code: self.room_code.clone(),
            peers: self.peer_list(),
        }
    }

    fn should_alert(&mut self, key: &str, cooldown: Duration) -> bool {
        let now = Instant::now();
        if let Some(prev) = self.alert_cooldowns.get(key) {
            if now.duration_since(*prev) < cooldown {
                return false;
            }
        }
        self.alert_cooldowns.insert(key.to_string(), now);
        true
    }
}

#[derive(Clone)]
struct NtfyConfig {
    server: String,
    topic: String,
    token: Option<String>,
}

#[derive(Clone, Default)]
struct AppState {
    room: Arc<RwLock<RoomState>>,
    http: reqwest::Client,
    admin_password: Option<String>,
    ntfy: Option<NtfyConfig>,
    co_leads: HashSet<String>,
}

#[derive(Serialize)]
struct PublicStatusResponse {
    mode: RoomMode,
}

#[derive(Serialize)]
struct AdminStateResponse {
    mode: RoomMode,
    room_code: Option<String>,
    peers: Vec<PeerInfo>,
}

#[derive(Deserialize)]
struct ModeRequest {
    mode: RoomMode,
}

#[derive(Deserialize)]
struct CodeRequest {
    room_code: String,
}

#[derive(Deserialize)]
struct RunRequest {
    language: String,
    code: String,
    #[serde(default)]
    stdin: String,
    #[serde(default)]
    room_code: Option<String>,
}

#[derive(Serialize)]
struct RunResponse {
    output: String,
}

#[derive(Deserialize, Serialize, Debug)]
#[serde(tag = "type")]
enum SignalMessage {
    #[serde(rename = "draw-stroke")]
    DrawStroke { stroke: serde_json::Value },
    #[serde(rename = "clear-draw")]
    ClearDraw,
    #[serde(rename = "join")]
    Join {
        username: String,
        #[serde(default)]
        room_code: Option<String>,
    },
    #[serde(rename = "chat")]
    Chat {
        from: String,
        text: String,
        timestamp: u64,
    },
    #[serde(rename = "offer")]
    Offer {
        from: String,
        to: String,
        sdp: serde_json::Value,
    },
    #[serde(rename = "answer")]
    Answer {
        from: String,
        to: String,
        sdp: serde_json::Value,
    },
    #[serde(rename = "ice")]
    Ice {
        from: String,
        to: String,
        candidate: serde_json::Value,
    },
    #[serde(rename = "code-update")]
    CodeUpdate { code: String, language: String },
    #[serde(rename = "pass-control")]
    PassControl { to: String },
    #[serde(rename = "reclaim-control")]
    ReclaimControl,
    #[serde(rename = "run-output")]
    RunOutput {
        by: String,
        language: String,
        output: String,
    },
}

fn starter_code() -> String {
    "// Tutor starts with editor control.\nfunction twoSum(nums, target) {\n  const map = new Map();\n  for (let i = 0; i < nums.length; i++) {\n    const need = target - nums[i];\n    if (map.has(need)) return [map.get(need), i];\n    map.set(nums[i], i);\n  }\n}\nconsole.log(twoSum([2, 7, 11, 15], 9));\n".to_string()
}

fn load_ntfy_config() -> Option<NtfyConfig> {
    let topic = std::env::var("NTFY_TOPIC").ok()?.trim().to_string();
    if topic.is_empty() {
        return None;
    }
    let server = std::env::var("NTFY_SERVER")
        .ok()
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "https://ntfy.sh".to_string());
    let token = std::env::var("NTFY_TOKEN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    Some(NtfyConfig {
        server,
        topic,
        token,
    })
}

fn load_co_leads() -> HashSet<String> {
    std::env::var("CO_LEADS")
        .unwrap_or_default()
        .split(',')
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty())
        .collect()
}

fn mode_label(mode: RoomMode) -> &'static str {
    match mode {
        RoomMode::Open => "open",
        RoomMode::Code => "code",
        RoomMode::Locked => "locked",
    }
}

fn send_ntfy_alert(
    http: reqwest::Client,
    cfg: Option<NtfyConfig>,
    title: &'static str,
    priority: &'static str,
    tags: &'static str,
    body: String,
) {
    let Some(cfg) = cfg else {
        return;
    };
    tokio::spawn(async move {
        let url = format!("{}/{}", cfg.server, cfg.topic);
        let mut req = http
            .post(url)
            .header("Title", title)
            .header("Priority", priority)
            .header("Tags", tags)
            .body(body);
        if let Some(tok) = cfg.token {
            req = req.bearer_auth(tok);
        }
        if let Err(e) = req.send().await {
            tracing::warn!("ntfy alert failed: {e}");
        }
    });
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt::init();

    let admin_password = std::env::var("ADMIN_PASSWORD")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    if admin_password.is_none() {
        tracing::warn!("ADMIN_PASSWORD is not set; /api/admin/* endpoints will return 401.");
    }

    let ntfy = load_ntfy_config();
    if ntfy.is_none() {
        tracing::info!("ntfy alerts disabled (NTFY_TOPIC not set).");
    }

    let state = AppState {
        room: Arc::new(RwLock::new(RoomState::default())),
        http: reqwest::Client::new(),
        admin_password,
        ntfy,
        co_leads: load_co_leads(),
    };

    {
        let mut room = state.room.write().await;
        room.language = "javascript".to_string();
        room.code = starter_code();
    }

    let app = Router::new()
        .route("/", get(index))
        .route("/admin", get(admin_page))
        .route("/api/status", get(public_status))
        .route("/api/admin/state", get(admin_state))
        .route("/api/admin/mode", post(admin_set_mode))
        .route("/api/admin/code", post(admin_set_code))
        .route("/api/admin/reset", post(admin_reset_room))
        .route("/api/admin/kick-all", post(admin_kick_all))
        .route("/ws", get(ws_handler))
        .route("/run", post(run_handler))
        .with_state(state);

    let port = std::env::var("PORT").unwrap_or_else(|_| "3000".to_string());
    let addr = format!("0.0.0.0:{port}");

    tracing::info!("DSA Room running at http://{}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

async fn index() -> impl IntoResponse {
    Html(include_str!("../static/index.html"))
}

async fn admin_page() -> impl IntoResponse {
    Html(include_str!("../static/admin.html"))
}

async fn public_status(State(state): State<AppState>) -> Json<PublicStatusResponse> {
    let room = state.room.read().await;
    Json(PublicStatusResponse { mode: room.mode })
}

fn check_admin_auth(headers: &HeaderMap, state: &AppState) -> Result<(), StatusCode> {
    let Some(expected) = state.admin_password.as_deref() else {
        return Err(StatusCode::UNAUTHORIZED);
    };

    let provided = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .map(str::trim);

    if provided == Some(expected) {
        Ok(())
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

async fn admin_state(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<AdminStateResponse>, StatusCode> {
    check_admin_auth(&headers, &state)?;
    let room = state.room.read().await;
    Ok(Json(room.admin_snapshot()))
}

async fn admin_set_mode(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<ModeRequest>,
) -> Result<Json<AdminStateResponse>, StatusCode> {
    check_admin_auth(&headers, &state)?;
    let mut room = state.room.write().await;
    room.mode = req.mode;
    let snapshot = room.admin_snapshot();
    broadcast(
        &room,
        serde_json::json!({ "type": "room-mode", "mode": room.mode }).to_string(),
    )
    .await;
    Ok(Json(snapshot))
}

async fn admin_set_code(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CodeRequest>,
) -> Result<Json<AdminStateResponse>, (StatusCode, String)> {
    if let Err(status) = check_admin_auth(&headers, &state) {
        return Err((status, "Unauthorized".to_string()));
    }
    let cleaned = req.room_code.trim().to_uppercase();
    if cleaned.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "Room code cannot be empty.".to_string()));
    }
    let mut room = state.room.write().await;
    room.room_code = Some(cleaned);
    Ok(Json(room.admin_snapshot()))
}

async fn admin_reset_room(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<AdminStateResponse>, StatusCode> {
    check_admin_auth(&headers, &state)?;
    let mut room = state.room.write().await;
    room.code = starter_code();
    room.language = "javascript".to_string();
    room.strokes.clear();
    room.last_output = None;

    let snapshot = room.admin_snapshot();
    broadcast(
        &room,
        serde_json::json!({
            "type": "room-reset",
            "code": room.code,
            "language": room.language
        })
        .to_string(),
    )
    .await;
    Ok(Json(snapshot))
}

async fn admin_kick_all(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<AdminStateResponse>, StatusCode> {
    check_admin_auth(&headers, &state)?;
    let mut room = state.room.write().await;
    let kick_msg = Message::Text(
        serde_json::json!({
            "type": "kicked",
            "reason": "Session ended by admin."
        })
        .to_string(),
    );
    for (_, tx) in room.peers.values() {
        let _ = tx.send(kick_msg.clone());
        let _ = tx.send(Message::Close(None));
    }
    room.peers.clear();
    room.tutor_id = None;
    room.driver_id = None;
    Ok(Json(room.admin_snapshot()))
}

fn code_matches(room: &RoomState, supplied: Option<&str>) -> bool {
    match room.mode {
        RoomMode::Open => true,
        RoomMode::Locked => false,
        RoomMode::Code => {
            let Some(expected) = room.room_code.as_deref() else {
                return false;
            };
            let given = supplied.unwrap_or("").trim();
            !given.is_empty() && given.eq_ignore_ascii_case(expected)
        }
    }
}

async fn run_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<RunRequest>,
) -> Result<Json<RunResponse>, (StatusCode, Json<RunResponse>)> {
    let header_code = headers
        .get("x-room-code")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let supplied_code = req.room_code.as_deref().or(header_code.as_deref());

    {
        let mut room = state.room.write().await;
        if !code_matches(&room, supplied_code) {
            let (mode, message) = match room.mode {
                RoomMode::Locked => ("locked", "Room is currently locked."),
                RoomMode::Code => ("code", "Invalid or missing room code."),
                RoomMode::Open => ("open", "Access denied."),
            };
            if room.should_alert(&format!("run-blocked:{mode}"), RUN_ALERT_COOLDOWN) {
                send_ntfy_alert(
                    state.http.clone(),
                    state.ntfy.clone(),
                    "DSA Room: Blocked Run",
                    "high",
                    "warning",
                    format!("Blocked /run ({}) in mode={mode}", req.language),
                );
            }
            return Err((
                StatusCode::FORBIDDEN,
                Json(RunResponse {
                    output: message.to_string(),
                }),
            ));
        }

        if room.should_alert(&format!("run-ok:{}", req.language), RUN_ALERT_COOLDOWN) {
            send_ntfy_alert(
                state.http.clone(),
                state.ntfy.clone(),
                "DSA Room: Remote Run",
                "default",
                "computer",
                format!(
                    "Remote /run executed ({}, {} in room)",
                    req.language,
                    room.peers.len()
                ),
            );
        }
    }

    let compiler = match req.language.as_str() {
        "c" => "gcc-15",
        "cpp" => "g++-15",
        "rust" => "rust-1.100",
        other => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(RunResponse {
                    output: format!("Unsupported remote language: {other}"),
                }),
            ));
        }
    };

    let api_key = match std::env::var("ONLINECOMPILER_API_KEY") {
        Ok(k) if !k.trim().is_empty() => k,
        _ => {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(RunResponse {
                    output: "Missing ONLINECOMPILER_API_KEY environment variable.".to_string(),
                }),
            ));
        }
    };

    let payload = serde_json::json!({
        "compiler": compiler,
        "code": req.code,
        "input": req.stdin,
    });

    let resp = state
        .http
        .post("https://api.onlinecompiler.io/api/run-code-sync/")
        .header("Authorization", api_key)
        .json(&payload)
        .send()
        .await;

    let resp = match resp {
        Ok(r) => r,
        Err(e) => {
            return Err((
                StatusCode::BAD_GATEWAY,
                Json(RunResponse {
                    output: format!("Failed to reach onlinecompiler.io: {e}"),
                }),
            ));
        }
    };

    let status = resp.status();
    let body_text = resp.text().await.unwrap_or_default();

    if !status.is_success() {
        return Err((
            StatusCode::BAD_GATEWAY,
            Json(RunResponse {
                output: format!("OnlineCompiler error ({status}): {body_text}"),
            }),
        ));
    }

    let parsed: serde_json::Value = serde_json::from_str(&body_text)
        .unwrap_or_else(|_| serde_json::json!({ "output": body_text }));

    let output = parsed
        .get("output")
        .or_else(|| parsed.get("stdout"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .unwrap_or(body_text);

    Ok(Json(RunResponse { output }))
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
) -> impl IntoResponse {
    ws.on_upgrade(|socket| handle_socket(socket, state))
}

async fn broadcast(room: &RoomState, payload: String) {
    let msg = Message::Text(payload);
    for (_, tx) in room.peers.values() {
        let _ = tx.send(msg.clone());
    }
}

async fn handle_socket(socket: WebSocket, state: AppState) {
    let peer_id = Uuid::new_v4().to_string()[..8].to_string();
    let (mut ws_sender, mut ws_receiver) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<Message>();

    let (dead_tx, mut dead_rx) = tokio::sync::oneshot::channel::<()>();
    let send_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if ws_sender.send(msg).await.is_err() {
                break;
            }
        }
        let _ = dead_tx.send(());
    });

    let mut ping_interval = tokio::time::interval(std::time::Duration::from_secs(25));
    ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut joined = false;

    loop {
        tokio::select! {
            _ = &mut dead_rx => {
                break;
            }
            _ = ping_interval.tick() => {
                if tx.send(Message::Ping(vec![])).is_err() {
                    break;
                }
            }
            incoming = ws_receiver.next() => {
                let Some(Ok(frame)) = incoming else {
                    break;
                };

                let text = match frame {
                    Message::Text(t) => t,
                    Message::Close(_) => break,
                    Message::Ping(_) | Message::Pong(_) => continue,
                    _ => continue,
                };

                let Ok(msg) = serde_json::from_str::<SignalMessage>(&text) else {
                    continue;
                };

                match msg {
                    SignalMessage::Join { username, room_code } => {
                        let clean_name = {
                            let trimmed = username.trim();
                            if trimmed.is_empty() {
                                format!("User-{}", &peer_id[..4])
                            } else {
                                trimmed.to_string()
                            }
                        };

                        let join_result = {
                            let mut room = state.room.write().await;

                            if !code_matches(&room, room_code.as_deref()) {
                                let reason = match room.mode {
                                    RoomMode::Locked => "Room is currently locked.",
                                    RoomMode::Code => "Invalid or missing room code.",
                                    RoomMode::Open => "Access denied.",
                                };
                                Err(reason.to_string())
                            } else {
                                // 1. Evict previous sessions with the same username (case-insensitive)
                                let target_lower = clean_name.to_lowercase();
                                let stale_ids: Vec<String> = room
                                    .peers
                                    .iter()
                                    .filter(|(id, (name, _))| {
                                        *id != &peer_id && name.to_lowercase() == target_lower
                                    })
                                    .map(|(id, _)| id.clone())
                                    .collect();

                                let mut stale_left_msgs = Vec::new();
                                for old_id in stale_ids {
                                    room.peers.remove(&old_id);
                                    stale_left_msgs.push(
                                        serde_json::json!({
                                            "type": "peer-left",
                                            "peer_id": old_id
                                        })
                                        .to_string(),
                                    );
                                    if room.tutor_id.as_deref() == Some(old_id.as_str()) {
                                        room.tutor_id = None;
                                    }
                                    if room.driver_id.as_deref() == Some(old_id.as_str()) {
                                        room.driver_id = None;
                                    }
                                }

                                // 2. Ensure tutor/driver point to active peers
                                if let Some(ref tid) = room.tutor_id {
                                    if !room.peers.contains_key(tid) {
                                        room.tutor_id = None;
                                    }
                                }
                                if room.tutor_id.is_none() {
                                    room.tutor_id = Some(peer_id.clone());
                                }
                                if let Some(ref did) = room.driver_id {
                                    if !room.peers.contains_key(did) {
                                        room.driver_id = room.tutor_id.clone();
                                    }
                                }
                                if room.driver_id.is_none() {
                                    room.driver_id = room.tutor_id.clone();
                                }

                                let existing_peers = room.peer_list();

                                room.peers
                                    .insert(peer_id.clone(), (clean_name.clone(), tx.clone()));
                                joined = true;

                                let peer_count = room.peers.len();
                                let mode = room.mode;
                                let alert_text = if room.should_alert(
                                    &format!("join:{}", clean_name.to_lowercase()),
                                    JOIN_ALERT_COOLDOWN,
                                ) {
                                    let role_tag = if state.co_leads.contains(&clean_name.to_lowercase()) {
                                        " [co-lead]"
                                    } else {
                                        ""
                                    };
                                    Some(format!(
                                        "{clean_name}{role_tag} joined (mode={}, {peer_count} in room)",
                                        mode_label(mode)
                                    ))
                                } else {
                                    None
                                };

                                let joined_msg = serde_json::json!({
                                    "type": "peer-joined",
                                    "peer": { "id": peer_id, "username": clean_name }
                                })
                                .to_string();

                                let welcome = serde_json::json!({
                                    "type": "welcome",
                                    "peer_id": peer_id,
                                    "username": clean_name,
                                    "peers": existing_peers,
                                    "tutor_id": room.tutor_id,
                                    "driver_id": room.driver_id,
                                    "code": room.code,
                                    "language": room.language,
                                    "strokes": room.strokes,
                                    "last_output": room.last_output,
                                    "mode": room.mode
                                })
                                .to_string();

                                let role_msgs = vec![
                                    serde_json::json!({
                                        "type": "tutor-changed",
                                        "tutor_id": room.tutor_id
                                    })
                                    .to_string(),
                                    serde_json::json!({
                                        "type": "driver-changed",
                                        "driver_id": room.driver_id
                                    })
                                    .to_string(),
                                ];

                                Ok((welcome, joined_msg, stale_left_msgs, role_msgs, alert_text))
                            }
                        };

                        match join_result {
                            Err(reason) => {
                                let _ = tx.send(Message::Text(
                                    serde_json::json!({
                                        "type": "join-denied",
                                        "reason": reason
                                    })
                                    .to_string(),
                                ));
                                let _ = tx.send(Message::Close(None));
                                break;
                            }
                            Ok((welcome, joined_msg, stale_left_msgs, role_msgs, alert_text)) => {
                                if let Some(text) = alert_text {
                                    send_ntfy_alert(
                                        state.http.clone(),
                                        state.ntfy.clone(),
                                        "DSA Room: Join",
                                        "default",
                                        "wave",
                                        text,
                                    );
                                }
                                {
                                    let room = state.room.read().await;
                                    for m in stale_left_msgs {
                                        broadcast(&room, m).await;
                                    }
                                    broadcast(&room, joined_msg).await;
                                    for m in role_msgs {
                                        broadcast(&room, m).await;
                                    }
                                }
                                let _ = tx.send(Message::Text(welcome));
                            }
                        }
                    }
                    SignalMessage::Chat { from, text: body, timestamp } => {
                        let room = state.room.read().await;
                        let payload = serde_json::json!({
                            "type": "chat",
                            "from": from,
                            "text": body,
                            "timestamp": timestamp
                        })
                        .to_string();
                        broadcast(&room, payload).await;
                    }
                    SignalMessage::Offer { ref to, .. }
                    | SignalMessage::Answer { ref to, .. }
                    | SignalMessage::Ice { ref to, .. } => {
                        let room = state.room.read().await;
                        if let Some((_, target_tx)) = room.peers.get(to) {
                            let _ = target_tx.send(Message::Text(text));
                        }
                    }
                    SignalMessage::CodeUpdate { code, language } => {
                        let mut room = state.room.write().await;
                        if room.driver_id.as_deref() == Some(peer_id.as_str()) {
                            room.code = code.clone();
                            room.language = language.clone();
                            let payload = Message::Text(
                                serde_json::json!({
                                    "type": "code-update",
                                    "from": peer_id,
                                    "code": code,
                                    "language": language
                                })
                                .to_string(),
                            );
                            for (id, (_, ptx)) in room.peers.iter() {
                                if id != &peer_id {
                                    let _ = ptx.send(payload.clone());
                                }
                            }
                        }
                    }
                    SignalMessage::PassControl { to } => {
                        let mut room = state.room.write().await;
                        let allowed = room.driver_id.as_deref() == Some(peer_id.as_str())
                            || room.tutor_id.as_deref() == Some(peer_id.as_str());
                        if allowed && room.peers.contains_key(&to) {
                            room.driver_id = Some(to.clone());
                            let payload = serde_json::json!({
                                "type": "driver-changed",
                                "driver_id": to
                            })
                            .to_string();
                            broadcast(&room, payload).await;
                        }
                    }
                    SignalMessage::ReclaimControl => {
                        let mut room = state.room.write().await;
                        if room.tutor_id.as_deref() == Some(peer_id.as_str()) {
                            room.driver_id = Some(peer_id.clone());
                            let payload = serde_json::json!({
                                "type": "driver-changed",
                                "driver_id": peer_id
                            })
                            .to_string();
                            broadcast(&room, payload).await;
                        }
                    }
                    SignalMessage::DrawStroke { stroke } => {
                        let mut room = state.room.write().await;
                        room.strokes.push(stroke.clone());
                        let payload = serde_json::json!({
                            "type": "draw-stroke",
                            "stroke": stroke
                        })
                        .to_string();
                        broadcast(&room, payload).await;
                    }
                    SignalMessage::ClearDraw => {
                        let mut room = state.room.write().await;
                        room.strokes.clear();
                        let payload = serde_json::json!({ "type": "clear-draw" }).to_string();
                        broadcast(&room, payload).await;
                    }
                    SignalMessage::RunOutput { by, language, output } => {
                        let mut room = state.room.write().await;
                        let sender_name = room
                            .peers
                            .get(&peer_id)
                            .map(|(name, _)| name.clone())
                            .unwrap_or(by);
                        let entry = serde_json::json!({
                            "by": sender_name,
                            "language": language,
                            "output": output
                        });
                        room.last_output = Some(entry);
                        let payload = serde_json::json!({
                            "type": "run-output",
                            "by": sender_name,
                            "language": language,
                            "output": output
                        })
                        .to_string();
                        broadcast(&room, payload).await;
                    }
                }
            }
        }
    }

    // Cleanup on disconnect
    let (left_msg, role_msgs) = {
        let mut room = state.room.write().await;
        let existed = room.peers.remove(&peer_id).is_some();

        let left_msg = if existed || joined {
            Some(
                serde_json::json!({
                    "type": "peer-left",
                    "peer_id": peer_id
                })
                .to_string(),
            )
        } else {
            None
        };

        let mut role_msgs = Vec::new();
        if room.peers.is_empty() {
            room.tutor_id = None;
            room.driver_id = None;
            role_msgs.push(
                serde_json::json!({ "type": "tutor-changed", "tutor_id": serde_json::Value::Null })
                    .to_string(),
            );
            role_msgs.push(
                serde_json::json!({ "type": "driver-changed", "driver_id": serde_json::Value::Null })
                    .to_string(),
            );
        } else {
            let next_id = room.peers.keys().next().cloned();
            if room.tutor_id.as_deref() == Some(peer_id.as_str()) {
                room.tutor_id = next_id.clone();
                role_msgs.push(
                    serde_json::json!({
                        "type": "tutor-changed",
                        "tutor_id": room.tutor_id
                    })
                    .to_string(),
                );
            }
            if room.driver_id.as_deref() == Some(peer_id.as_str()) {
                room.driver_id = room.tutor_id.clone().or(next_id);
                role_msgs.push(
                    serde_json::json!({
                        "type": "driver-changed",
                        "driver_id": room.driver_id
                    })
                    .to_string(),
                );
            }
        }

        (left_msg, role_msgs)
    };

    {
        let room = state.room.read().await;
        if let Some(m) = left_msg {
            broadcast(&room, m).await;
        }
        for m in role_msgs {
            broadcast(&room, m).await;
        }
    }

    send_task.abort();
}
