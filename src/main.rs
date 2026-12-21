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

type Tx = mpsc::UnboundedSender<Message>;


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
    #[serde(rename = "run-output")]
    RunOutput {
        by: String,
        language: String,
        output: String,
    },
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
                    SignalMessage::Join { username } => {
                        let clean_name = {
                            let trimmed = username.trim();
                            if trimmed.is_empty() {
                                format!("User-{}", &peer_id[..4])
                            } else {
                                trimmed.to_string()
                            }
                        };

                        let (welcome, joined_msg, stale_left_msgs, role_msgs) = {
                            let mut room = state.room.write().await;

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

                            let existing_peers: Vec<PeerInfo> = room
                                .peers
                                .iter()
                                .map(|(id, (name, _))| PeerInfo {
                                    id: id.clone(),
                                    username: name.clone(),
                                })
                                .collect();

                            room.peers
                                .insert(peer_id.clone(), (clean_name.clone(), tx.clone()));
                            joined = true;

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
                                "last_output": room.last_output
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

                            (welcome, joined_msg, stale_left_msgs, role_msgs)
                        };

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
