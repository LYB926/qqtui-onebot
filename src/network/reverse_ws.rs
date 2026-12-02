use crate::{
    config::ReverseWsConfig,
    onebot::{
        OneBotEngine, now_unix_secs,
        types::{ActionRequest, ActionResponse, heartbeat_event, lifecycle_connect_event},
    },
};
use anyhow::{Context, Result};
use futures::{SinkExt, StreamExt};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::sync::{broadcast, mpsc, watch};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, http::HeaderValue, protocol::Message},
};

pub fn spawn_reverse_ws_worker(
    name: String,
    cfg: ReverseWsConfig,
    engine: Arc<OneBotEngine>,
    events_tx: broadcast::Sender<Value>,
    mut shutdown: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        let reconnect_delay = Duration::from_millis(cfg.reconnect_interval_ms.max(500));
        loop {
            if *shutdown.borrow() {
                break;
            }
            let snap = engine.bridge.snapshot().await;
            if !snap.online || snap.account.is_empty() {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = tokio::time::sleep(Duration::from_secs(1)) => continue,
                }
            }

            match run_single_session(
                &name,
                &cfg,
                &snap.account,
                &engine,
                &events_tx,
                &mut shutdown,
            )
            .await
            {
                Ok(()) => break,
                Err(err) => {
                    tracing::warn!(adapter = %name, url = %cfg.url, "反向 WebSocket 会话断开：{err}");
                    tokio::select! {
                        _ = shutdown.changed() => break,
                        _ = tokio::time::sleep(reconnect_delay) => {}
                    }
                }
            }
        }
    });
}

async fn run_single_session(
    name: &str,
    cfg: &ReverseWsConfig,
    self_uin: &str,
    engine: &Arc<OneBotEngine>,
    events_tx: &broadcast::Sender<Value>,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let mut request = cfg
        .url
        .as_str()
        .into_client_request()
        .with_context(|| format!("无效的反向 WebSocket URL：{}", cfg.url))?;
    {
        let headers = request.headers_mut();
        headers.insert(
            "X-Self-ID",
            HeaderValue::from_str(self_uin).context("无效的 X-Self-ID")?,
        );
        headers.insert("X-Client-Role", HeaderValue::from_static("Universal"));
        headers.insert("User-Agent", HeaderValue::from_static("OneBot/11"));
        if !cfg.token.is_empty() {
            let bearer = format!("Bearer {}", cfg.token);
            headers.insert(
                "Authorization",
                HeaderValue::from_str(&bearer).context("无效的 Token Header")?,
            );
        }
    }

    let (ws_stream, _) = connect_async(request)
        .await
        .with_context(|| format!("连接反向 WebSocket 失败：{}", cfg.url))?;
    tracing::info!(adapter = %name, url = %cfg.url, self_id = %self_uin, "OneBot v11 反向 WebSocket 已连接");

    let (mut sink, mut stream) = ws_stream.split();
    let (ctrl_tx, mut ctrl_rx) = mpsc::channel::<Message>(256);
    let (ev_tx, mut ev_rx) = mpsc::channel::<Message>(512);

    let self_id_num = self_uin.parse::<i64>().unwrap_or(0);
    let connect_ev = serde_json::to_string(&lifecycle_connect_event(self_id_num, now_unix_secs()))?;
    ctrl_tx.send(Message::Text(connect_ev.into())).await.ok();

    let mut events_rx = events_tx.subscribe();
    let heartbeat_ms = cfg.heartbeat_interval_ms;
    let mut heartbeat_tick = tokio::time::interval(Duration::from_millis(if heartbeat_ms > 0 {
        heartbeat_ms
    } else {
        60_000
    }));
    // Skip immediate first tick
    heartbeat_tick.tick().await;

    let writer_task = tokio::spawn(async move {
        loop {
            let msg = tokio::select! {
                biased;
                Some(ctrl) = ctrl_rx.recv() => ctrl,
                Some(ev) = ev_rx.recv() => ev,
                else => break,
            };
            if sink.send(msg).await.is_err() {
                break;
            }
        }
        let _ = sink.close().await;
    });

    let result = loop {
        tokio::select! {
            _ = shutdown.changed() => break Ok(()),
            _ = heartbeat_tick.tick(), if heartbeat_ms > 0 => {
                let snap = engine.bridge.snapshot().await;
                let hb = heartbeat_event(self_id_num, now_unix_secs(), snap.online, heartbeat_ms);
                if let Ok(s) = serde_json::to_string(&hb) {
                    let _ = ctrl_tx.try_send(Message::Text(s.into()));
                }
            }
            ev = events_rx.recv() => {
                match ev {
                    Ok(payload) => {
                        if let Ok(s) = serde_json::to_string(&payload)
                            && ev_tx.send(Message::Text(s.into())).await.is_err()
                        {
                            break Err(anyhow::anyhow!("反向 WebSocket 发送通道已关闭"));
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        tracing::warn!(adapter = %name, "事件广播滞后，丢弃 {n} 条消息");
                    }
                    Err(broadcast::error::RecvError::Closed) => break Ok(()),
                }
            }
            incoming = stream.next() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        spawn_action_handler(engine.clone(), ctrl_tx.clone(), text.to_string());
                    }
                    Some(Ok(Message::Binary(bin))) => {
                        if let Ok(text) = String::from_utf8(bin.to_vec()) {
                            spawn_action_handler(engine.clone(), ctrl_tx.clone(), text);
                        }
                    }
                    Some(Ok(Message::Ping(data))) => {
                        let _ = ctrl_tx.try_send(Message::Pong(data));
                    }
                    Some(Ok(Message::Pong(_))) => {}
                    Some(Ok(Message::Close(_))) | None => {
                        break Err(anyhow::anyhow!("远端关闭了 WebSocket 连接"));
                    }
                    Some(Ok(_)) => {}
                    Some(Err(e)) => {
                        break Err(anyhow::anyhow!("WebSocket 读取错误：{e}"));
                    }
                }
            }
        }
    };

    drop(ctrl_tx);
    drop(ev_tx);
    let _ = writer_task.await;
    result
}

fn spawn_action_handler(engine: Arc<OneBotEngine>, ctrl_tx: mpsc::Sender<Message>, raw: String) {
    tokio::spawn(async move {
        let response = match serde_json::from_str::<ActionRequest>(&raw) {
            Ok(req) => engine.execute_action(req).await,
            Err(e) => {
                let echo = serde_json::from_str::<Value>(&raw)
                    .ok()
                    .and_then(|v| v.get("echo").cloned());
                ActionResponse::err(1400, format!("JSON 请求解析失败：{e}"), echo)
            }
        };
        if let Ok(serialized) = serde_json::to_string(&response) {
            let _ = ctrl_tx.send(Message::Text(serialized.into())).await;
        }
    });
}
