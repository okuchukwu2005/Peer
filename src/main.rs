use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::StatusCode,
    response::{Html, IntoResponse},
    routing::{get, post},
    Json, Router,
};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::{mpsc, RwLock};
use uuid::Uuid;

type Tx = mpsc::UnboundedSender<String>;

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
}

#[derive(Clone, Default)]
struct AppState {
    room: Arc<RwLock<RoomState>>,
    http: reqwest::Client,
}

#[derive(Deserialize)]
struct RunRequest {
    language: String,
    code: String,
    #[serde(default)]
    stdin: String,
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
    Join { username: String },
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
}

#[tokio::main]


async fn main() {

	dotenvy::dotenv().ok();

    tracing_subscriber::fmt::init();
    let state = AppState {
        room: Arc::new(RwLock::new(RoomState::default())),
        http: reqwest::Client::new(),
    };

    {
        let mut room = state.room.write().await;
        room.language = "javascript".to_string();
        room.code = "// Tutor starts with editor control.\nfunction twoSum(nums, target) {\n  const map = new Map();\n  for (let i = 0; i < nums.length; i++) {\n    const need = target - nums[i];\n    if (map.has(need)) return [map.get(need), i];\n    map.set(nums[i], i);\n  }\n}\nconsole.log(twoSum([2, 7, 11, 15], 9));\n".to_string();
    }

    let app = Router::new()
        .route("/", get(index))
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

async fn run_handler(
    State(state): State<AppState>,
    Json(req): Json<RunRequest>,
) -> Result<Json<RunResponse>, (StatusCode, Json<RunResponse>)> {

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

    let parsed: serde_json::Value = serde_json::from_str(&body_text).unwrap_or_else(|_| {
        serde_json::json!({ "output": body_text })
    });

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
    for (_, tx) in room.peers.values() {
        let _ = tx.send(payload.clone());
    }
}

async fn handle_socket(socket: WebSocket, state: AppState) {
    let peer_id = Uuid::new_v4().to_string()[..8].to_string();
    let (mut ws_sender, mut ws_receiver) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();

    let send_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if ws_sender.send(Message::Text(msg)).await.is_err() {
                break;
            }
        }
    });

    while let Some(Ok(Message::Text(text))) = ws_receiver.next().await {
        let Ok(msg) = serde_json::from_str::<SignalMessage>(&text) else {
            continue;
        };

        match msg {
            SignalMessage::Join { username } => {
                let clean_name = {
                    let trimmed = username.trim();
                    if trimmed.is_empty() {
                        format!("User-{}", &peer_id[..4])
                    } else {
                        trimmed.to_string()
                    }
                };

                let mut room = state.room.write().await;
                if room.tutor_id.is_none() {
                    room.tutor_id = Some(peer_id.clone());
                    room.driver_id = Some(peer_id.clone());
                }

                let existing_peers: Vec<PeerInfo> = room
                    .peers
                    .iter()
                    .map(|(id, (name, _))| PeerInfo {
                        id: id.clone(),
                        username: name.clone(),
                    })
                    .collect();

                let joined_msg = serde_json::json!({
                    "type": "peer-joined",
                    "peer": { "id": peer_id, "username": clean_name }
                })
                .to_string();
                broadcast(&room, joined_msg).await;

                room.peers.insert(peer_id.clone(), (clean_name.clone(), tx.clone()));

                let welcome = serde_json::json!({
                    "type": "welcome",
                    "peer_id": peer_id,
                    "username": clean_name,
                    "peers": existing_peers,
                    "tutor_id": room.tutor_id,
                    "driver_id": room.driver_id,
                    "code": room.code,
                    "language": room.language,
                    "strokes": room.strokes
                })
                .to_string();

                let _ = tx.send(welcome);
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
                    let _ = target_tx.send(text);
                }
            }
            SignalMessage::CodeUpdate { code, language } => {
                let mut room = state.room.write().await;
                if room.driver_id.as_deref() == Some(peer_id.as_str()) {
                    room.code = code.clone();
                    room.language = language.clone();
                    let payload = serde_json::json!({
                        "type": "code-update",
                        "from": peer_id,
                        "code": code,
                        "language": language
                    })
                    .to_string();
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
                if room.driver_id.as_deref() == Some(peer_id.as_str())
                    || room.tutor_id.as_deref() == Some(peer_id.as_str())
                {
                    room.strokes.push(stroke.clone());
                    let payload = serde_json::json!({
                        "type": "draw-stroke",
                        "stroke": stroke
                    })
                    .to_string();
                    broadcast(&room, payload).await;
                }
            }
            SignalMessage::ClearDraw => {
                let mut room = state.room.write().await;
                if room.driver_id.as_deref() == Some(peer_id.as_str())
                    || room.tutor_id.as_deref() == Some(peer_id.as_str())
                {
                    room.strokes.clear();
                    let payload = serde_json::json!({ "type": "clear-draw" }).to_string();
                    broadcast(&room, payload).await;
                }
            }
        }
    }

    {
        let mut room = state.room.write().await;
        room.peers.remove(&peer_id);

        let left_msg = serde_json::json!({
            "type": "peer-left",
            "peer_id": peer_id
        })
        .to_string();
        broadcast(&room, left_msg).await;

        let next_id = room.peers.keys().next().cloned();
        if room.tutor_id.as_deref() == Some(peer_id.as_str()) {
            room.tutor_id = next_id.clone();
            let tutor_msg = serde_json::json!({
                "type": "tutor-changed",
                "tutor_id": room.tutor_id
            })
            .to_string();
            broadcast(&room, tutor_msg).await;
        }
        if room.driver_id.as_deref() == Some(peer_id.as_str()) {
            room.driver_id = room.tutor_id.clone().or(next_id);
            let driver_msg = serde_json::json!({
                "type": "driver-changed",
                "driver_id": room.driver_id
            })
            .to_string();
            broadcast(&room, driver_msg).await;
        }
    }

    send_task.abort();
}
