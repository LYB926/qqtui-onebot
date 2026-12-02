pub mod reverse_ws;
pub mod server;

use crate::{bridge::BridgeEvent, onebot::OneBotEngine};
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::{Semaphore, broadcast, watch};

const MAX_CONCURRENT_INBOUND_MEDIA: usize = 8;

fn event_has_heavy_io(ev: &BridgeEvent) -> bool {
    if ev.kind == "messages.invalidated" {
        return ev.peer.is_some() && ev.msg_seq.is_some();
    }
    if ev.kind == "messages" {
        return ev
            .messages
            .iter()
            .any(|m| m.attachments.iter().any(|a| a.kind != "emoji"));
    }
    false
}

pub async fn run_gateway(
    engine: Arc<OneBotEngine>,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let (ob_events_tx, _) = broadcast::channel::<Value>(512);

    // Bridge -> OneBot event pump (fast inline path for text; bounded concurrency for media)
    {
        let engine_clone = engine.clone();
        let tx = ob_events_tx.clone();
        let mut bridge_rx = engine.bridge.subscribe_events();
        let mut stop = shutdown.clone();
        let media_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_INBOUND_MEDIA));
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = stop.changed() => break,
                    ev = bridge_rx.recv() => {
                        match ev {
                            Ok(bridge_ev) => {
                                if event_has_heavy_io(&bridge_ev) {
                                    let eng = engine_clone.clone();
                                    let out = tx.clone();
                                    let sem = media_sem.clone();
                                    tokio::spawn(async move {
                                        let Ok(_permit) = sem.acquire_owned().await else {
                                            return;
                                        };
                                        for payload in eng.handle_bridge_event(bridge_ev).await {
                                            let _ = out.send(payload);
                                        }
                                    });
                                } else {
                                    for payload in engine_clone.handle_bridge_event(bridge_ev).await {
                                        let _ = tx.send(payload);
                                    }
                                }
                            }
                            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                                tracing::warn!("桥接事件消费滞后，跳过 {skipped} 条事件");
                            }
                            Err(broadcast::error::RecvError::Closed) => break,
                        }
                    }
                }
            }
        });
    }

    // Spawn Reverse WebSocket clients
    for (idx, rws_cfg) in engine.config.reverse_ws.iter().enumerate() {
        if rws_cfg.enable && !rws_cfg.url.trim().is_empty() {
            reverse_ws::spawn_reverse_ws_worker(
                format!("reverse-ws-{idx}"),
                rws_cfg.clone(),
                engine.clone(),
                ob_events_tx.clone(),
                shutdown.clone(),
            );
        }
    }

    // Spawn optional Forward HTTP + WebSocket server
    if engine.config.server.enable {
        server::spawn_http_ws_server(
            engine.config.server.clone(),
            engine.clone(),
            ob_events_tx.clone(),
            shutdown.clone(),
        )
        .await?;
    }

    let _ = shutdown.changed().await;
    Ok(())
}
