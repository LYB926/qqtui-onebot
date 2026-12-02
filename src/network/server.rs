use crate::{
    config::ServerConfig,
    onebot::{
        OneBotEngine, now_unix_secs,
        types::{ActionRequest, ActionResponse, heartbeat_event, lifecycle_connect_event},
    },
};
use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{
        Path, Query, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures::{SinkExt, StreamExt};
use serde_json::{Map, Value};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::{broadcast, mpsc, watch},
};

#[derive(Clone)]
struct ServerState {
    cfg: ServerConfig,
    engine: Arc<OneBotEngine>,
    events_tx: broadcast::Sender<Value>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WsRole {
    Universal,
    ApiOnly,
    EventOnly,
}

pub async fn spawn_http_ws_server(
    cfg: ServerConfig,
    engine: Arc<OneBotEngine>,
    events_tx: broadcast::Sender<Value>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<u16> {
    let listener = TcpListener::bind((cfg.host.as_str(), cfg.port))
        .await
        .with_context(|| format!("监听正向服务 {}:{} 失败", cfg.host, cfg.port))?;
    let bound_port = listener.local_addr()?.port();
    tracing::info!(host = %cfg.host, port = bound_port, "OneBot v11 正向 HTTP/WS 服务已启动");

    let state = ServerState {
        cfg,
        engine,
        events_tx,
    };

    let app = Router::new()
        .route("/", get(ws_universal).post(http_root_post))
        .route("/ws", get(ws_universal))
        .route("/ws/", get(ws_universal))
        .route("/api", get(ws_api))
        .route("/api/", get(ws_api))
        .route("/event", get(ws_event))
        .route("/event/", get(ws_event))
        .route("/{action}", post(http_action_post).get(http_action_get))
        .with_state(state);

    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = shutdown.changed().await;
            })
            .await;
    });

    Ok(bound_port)
}

fn check_auth(expected_token: &str, headers: &HeaderMap, query: &HashMap<String, String>) -> bool {
    if expected_token.is_empty() {
        return true;
    }
    if let Some(q_token) = query.get("access_token")
        && q_token == expected_token
    {
        return true;
    }
    if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
        let token = auth
            .strip_prefix("Bearer ")
            .or_else(|| auth.strip_prefix("Token "))
            .unwrap_or(auth)
            .trim();
        if token == expected_token {
            return true;
        }
    }
    false
}

async fn http_root_post(
    State(state): State<ServerState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    Json(body): Json<ActionRequest>,
) -> Response {
    if !check_auth(&state.cfg.token, &headers, &query) {
        return (
            StatusCode::FORBIDDEN,
            Json(ActionResponse::err(1403, "token 验证失败", None)),
        )
            .into_response();
    }
    Json(state.engine.execute_action(body).await).into_response()
}

async fn http_action_post(
    State(state): State<ServerState>,
    Path(action): Path<String>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    body: Option<Json<Value>>,
) -> Response {
    if !check_auth(&state.cfg.token, &headers, &query) {
        return (
            StatusCode::FORBIDDEN,
            Json(ActionResponse::err(1403, "token 验证失败", None)),
        )
            .into_response();
    }
    let params = body
        .map(|Json(v)| v)
        .unwrap_or_else(|| Value::Object(Map::new()));
    let req = ActionRequest {
        action,
        params,
        echo: None,
    };
    Json(state.engine.execute_action(req).await).into_response()
}

async fn http_action_get(
    State(state): State<ServerState>,
    Path(action): Path<String>,
    headers: HeaderMap,
    Query(mut query): Query<HashMap<String, String>>,
) -> Response {
    if !check_auth(&state.cfg.token, &headers, &query) {
        return (
            StatusCode::FORBIDDEN,
            Json(ActionResponse::err(1403, "token 验证失败", None)),
        )
            .into_response();
    }
    query.remove("access_token");
    let mut params = Map::new();
    for (k, v) in query {
        params.insert(k, Value::String(v));
    }
    let req = ActionRequest {
        action,
        params: Value::Object(params),
        echo: None,
    };
    Json(state.engine.execute_action(req).await).into_response()
}

async fn ws_universal(
    State(state): State<ServerState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    ws: WebSocketUpgrade,
) -> Response {
    upgrade_with_role(state, headers, query, ws, WsRole::Universal)
}

async fn ws_api(
    State(state): State<ServerState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    ws: WebSocketUpgrade,
) -> Response {
    upgrade_with_role(state, headers, query, ws, WsRole::ApiOnly)
}

async fn ws_event(
    State(state): State<ServerState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    ws: WebSocketUpgrade,
) -> Response {
    upgrade_with_role(state, headers, query, ws, WsRole::EventOnly)
}

fn upgrade_with_role(
    state: ServerState,
    headers: HeaderMap,
    query: HashMap<String, String>,
    ws: WebSocketUpgrade,
    role: WsRole,
) -> Response {
    if !check_auth(&state.cfg.token, &headers, &query) {
        return (
            StatusCode::FORBIDDEN,
            Json(ActionResponse::err(1403, "token 验证失败", None)),
        )
            .into_response();
    }
    ws.on_upgrade(move |socket| handle_ws_client(socket, state, role))
}

async fn handle_ws_client(socket: WebSocket, state: ServerState, role: WsRole) {
    let (mut sink, mut stream) = socket.split();
    let (out_tx, mut out_rx) = mpsc::channel::<Message>(512);

    let push_events = matches!(role, WsRole::Universal | WsRole::EventOnly);
    let accept_actions = matches!(role, WsRole::Universal | WsRole::ApiOnly);

    let snap = state.engine.bridge.snapshot().await;
    let self_id = snap.account.parse::<i64>().unwrap_or(0);
    if push_events
        && let Ok(s) = serde_json::to_string(&lifecycle_connect_event(self_id, now_unix_secs()))
    {
        let _ = out_tx.send(Message::Text(s.into())).await;
    }

    let mut events_rx = state.events_tx.subscribe();
    let hb_ms = state.cfg.heartbeat_interval_ms;
    let mut hb_tick = tokio::time::interval(Duration::from_millis(if hb_ms > 0 {
        hb_ms
    } else {
        60_000
    }));
    hb_tick.tick().await;

    let writer = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            if sink.send(msg).await.is_err() {
                break;
            }
        }
        let _ = sink.close().await;
    });

    loop {
        tokio::select! {
            _ = hb_tick.tick(), if push_events && hb_ms > 0 => {
                let s = state.engine.bridge.snapshot().await;
                let id = s.account.parse::<i64>().unwrap_or(0);
                let hb = heartbeat_event(id, now_unix_secs(), s.online, hb_ms);
                if let Ok(raw) = serde_json::to_string(&hb) {
                    let _ = out_tx.try_send(Message::Text(raw.into()));
                }
            }
            ev = events_rx.recv(), if push_events => {
                match ev {
                    Ok(payload) => {
                        if let Ok(raw) = serde_json::to_string(&payload)
                            && out_tx.send(Message::Text(raw.into())).await.is_err()
                        {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            msg = stream.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) if accept_actions => {
                        let engine = state.engine.clone();
                        let tx = out_tx.clone();
                        let raw = text.to_string();
                        tokio::spawn(async move {
                            let resp = match serde_json::from_str::<ActionRequest>(&raw) {
                                Ok(req) => engine.execute_action(req).await,
                                Err(e) => ActionResponse::err(1400, format!("JSON 解析失败：{e}"), None),
                            };
                            if let Ok(s) = serde_json::to_string(&resp) {
                                let _ = tx.send(Message::Text(s.into())).await;
                            }
                        });
                    }
                    Some(Ok(Message::Ping(data))) => {
                        let _ = out_tx.try_send(Message::Pong(data));
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Err(_)) => break,
                    _ => {}
                }
            }
        }
    }

    drop(out_tx);
    let _ = writer.await;
}
