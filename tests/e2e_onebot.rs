use axum::{
    Router,
    extract::{
        State, WebSocketUpgrade,
        ws::{Message as AxumWsMsg, WebSocket},
    },
    http::HeaderMap,
    response::IntoResponse,
    routing::get,
};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use futures::{SinkExt, StreamExt};
use image::{ImageBuffer, Rgba};
use qqtui_onebot::{
    bridge::BridgeClient,
    config::{AppPaths, Config, InboundMediaMode, MediaConfig, ReverseWsConfig, ServerConfig},
    network::run_gateway,
    onebot::OneBotEngine,
    store::Store,
};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, UnixListener},
    sync::{Mutex, mpsc, watch},
};

fn tiny_png_bytes() -> Vec<u8> {
    let img: ImageBuffer<Rgba<u8>, Vec<u8>> =
        ImageBuffer::from_pixel(2, 3, Rgba([255, 0, 128, 255]));
    let mut cursor = std::io::Cursor::new(Vec::new());
    img.write_to(&mut cursor, image::ImageFormat::Png).unwrap();
    cursor.into_inner()
}

fn now_secs_str() -> String {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        .to_string()
}

#[derive(Clone)]
struct MockAstrBotState {
    headers_tx: mpsc::UnboundedSender<HeaderMap>,
    incoming_tx: mpsc::UnboundedSender<Value>,
    commands_rx: Arc<Mutex<mpsc::UnboundedReceiver<Value>>>,
}

async fn astrbot_ws_upgrade(
    State(state): State<MockAstrBotState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    let _ = state.headers_tx.send(headers);
    ws.on_upgrade(move |socket| handle_astrbot_socket(socket, state))
}

async fn handle_astrbot_socket(socket: WebSocket, state: MockAstrBotState) {
    let (mut sink, mut stream) = socket.split();
    let incoming_tx = state.incoming_tx.clone();
    let reader = tokio::spawn(async move {
        while let Some(Ok(msg)) = stream.next().await {
            if let AxumWsMsg::Text(t) = msg
                && let Ok(val) = serde_json::from_str::<Value>(&t)
            {
                let _ = incoming_tx.send(val);
            }
        }
    });

    let mut cmd_rx = state.commands_rx.lock().await;
    while let Some(cmd) = cmd_rx.recv().await {
        if sink
            .send(AxumWsMsg::Text(serde_json::to_string(&cmd).unwrap().into()))
            .await
            .is_err()
        {
            break;
        }
    }
    reader.abort();
}

#[tokio::test]
async fn end_to_end_reverse_ws_astrbot_conversation_and_merged_forward() {
    let temp = tempfile::tempdir().unwrap();
    let sock_path = temp.path().join("bridge.sock");
    let sample_img_path = temp.path().join("inbound.png");
    let png_bytes = tiny_png_bytes();
    std::fs::write(&sample_img_path, &png_bytes).unwrap();

    // 1. Start mock qqtui bridge Unix Socket server
    let unix_listener = UnixListener::bind(&sock_path).unwrap();
    let (bridge_push_tx, mut bridge_push_rx) = mpsc::unbounded_channel::<Value>();
    let recorded_calls: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let recorded_clone = recorded_calls.clone();
    let inbound_img_for_bridge = sample_img_path.clone();

    tokio::spawn(async move {
        let (stream, _) = unix_listener.accept().await.unwrap();
        let (reader, writer) = stream.into_split();
        let writer = Arc::new(Mutex::new(writer));
        let writer_for_push = writer.clone();

        tokio::spawn(async move {
            while let Some(ev) = bridge_push_rx.recv().await {
                let line = format!("{}\n", serde_json::to_string(&ev).unwrap());
                let _ = writer_for_push
                    .lock()
                    .await
                    .write_all(line.as_bytes())
                    .await;
            }
        });

        let mut lines = BufReader::new(reader).lines();
        let mut next_msg_id = 9000u64;
        while let Ok(Some(line)) = lines.next_line().await {
            let req: Value = serde_json::from_str(&line).unwrap();
            let id = req["id"].as_u64().unwrap();
            let method = req["method"].as_str().unwrap().to_owned();
            let params = req["params"].clone();
            recorded_clone
                .lock()
                .await
                .push((method.clone(), params.clone()));

            let result = match method.as_str() {
                "events.subscribe" | "host.status" => json!({
                    "protocol_version": 2,
                    "phase": "ready",
                    "account": "10001",
                    "self_uid": "u_bot",
                    "epoch": "epoch-1",
                    "seq": 1,
                    "qq_version": "3.2.36-55123",
                    "errors": [],
                    "capabilities": ["identity_metadata", "profiles_resolve", "multi_relay", "reactions"]
                }),
                "profiles.info" => json!({
                    "uid": params["uid"],
                    "uin": "10001",
                    "nick": "佳代子Bot",
                    "remark": "",
                    "signature": "hello"
                }),
                "profiles.resolve" => json!({
                    "uin_to_uid": { "10001": "u_bot", "456789": "u_alice" },
                    "uid_to_uin": { "u_bot": "10001", "u_alice": "456789", "u_admin": "888888" }
                }),
                "members.list" => json!({
                    "items": [
                        {
                            "uid": "u_alice",
                            "uin": "456789",
                            "name": "Alice群名片",
                            "nick": "Alice",
                            "card": "Alice群名片",
                            "role": "admin",
                            "title": "群主助手",
                            "join_time": "1700000000",
                            "last_sent_time": "1700000100",
                            "shut_up_timestamp": "0"
                        }
                    ]
                }),
                "messages.send" => {
                    next_msg_id += 1;
                    let assigned = next_msg_id.to_string();
                    json!({
                        "request_id": params["request_id"],
                        "account": "10001",
                        "peer": params["peer"],
                        "native_id": assigned,
                        "message_id": assigned,
                        "state": "confirmed"
                    })
                }
                "messages.relay" => {
                    next_msg_id += 1;
                    let card_id = next_msg_id.to_string();
                    let w = writer.clone();
                    let target = params["target"].clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        let ev = json!({
                            "jsonrpc": "2.0",
                            "method": "event",
                            "params": {
                                "epoch": "epoch-1",
                                "seq": 99,
                                "account": "10001",
                                "kind": "messages",
                                "messages": [{
                                    "account": "10001",
                                    "peer": target,
                                    "id": card_id,
                                    "seq": "500",
                                    "time": now_secs_str(),
                                    "sender": "佳代子Bot",
                                    "sender_uid": "u_bot",
                                    "sender_uin": "10001",
                                    "is_self": true,
                                    "send_status": 2,
                                    "text": "[合并转发聊天记录]",
                                    "forward": "{\"app\":\"com.tencent.multimsg\"}"
                                }]
                            }
                        });
                        let _ = w.lock().await.write_all(format!("{ev}\n").as_bytes()).await;
                    });
                    json!({ "result": 0 })
                }
                "messages.forward" => json!({
                    "messages": [{
                        "account": "10001",
                        "peer": params["peer"],
                        "id": "9002",
                        "seq": "501",
                        "time": now_secs_str(),
                        "sender": "佳代子Bot",
                        "sender_uid": "u_bot",
                        "sender_uin": "10001",
                        "sender_nick": "佳代子Bot",
                        "is_self": true,
                        "text": "共找到 3 条结果",
                        "parts": [{ "type": "text", "text": "共找到 3 条结果" }]
                    }]
                }),
                "messages.get" => json!({
                    "messages": [{
                        "account": "10001",
                        "peer": params["peer"],
                        "id": params["ids"][0],
                        "seq": "88",
                        "time": now_secs_str(),
                        "sender": "Alice群名片",
                        "sender_uid": "u_alice",
                        "sender_uin": "456789",
                        "sender_nick": "Alice",
                        "sender_card": "Alice群名片",
                        "is_self": false,
                        "text": "原始消息内容",
                        "parts": [{ "type": "text", "text": "原始消息内容" }]
                    }]
                }),
                "media.resolve" => json!({
                    "path": inbound_img_for_bridge.to_string_lossy()
                }),
                "reactions.set" | "messages.recall" | "messages.read" => json!({ "result": 0 }),
                other => panic!("unexpected RPC method in mock bridge: {other}"),
            };

            let reply = json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": result,
            });
            writer
                .lock()
                .await
                .write_all(format!("{reply}\n").as_bytes())
                .await
                .unwrap();
        }
    });

    // 2. Start Mock AstrBot Reverse WebSocket Server
    let (headers_tx, mut headers_rx) = mpsc::unbounded_channel();
    let (incoming_tx, mut incoming_rx) = mpsc::unbounded_channel();
    let (commands_tx, commands_rx) = mpsc::unbounded_channel();

    let ws_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();
    let astrbot_app = Router::new()
        .route("/ws", get(astrbot_ws_upgrade))
        .with_state(MockAstrBotState {
            headers_tx,
            incoming_tx,
            commands_rx: Arc::new(Mutex::new(commands_rx)),
        });
    tokio::spawn(async move {
        let _ = axum::serve(ws_listener, astrbot_app).await;
    });

    // 3. Start qqtui-onebot engine + gateway
    let cfg = Config {
        account: "10001".into(),
        bridge_socket: Some(sock_path.clone()),
        media: MediaConfig {
            inbound_mode: InboundMediaMode::Base64,
            ..Default::default()
        },
        reverse_ws: vec![ReverseWsConfig {
            enable: true,
            url: format!("ws://127.0.0.1:{ws_port}/ws"),
            token: "astrbot-secret".into(),
            reconnect_interval_ms: 500,
            heartbeat_interval_ms: 0,
        }],
        server: ServerConfig {
            enable: false,
            ..Default::default()
        },
        ..Default::default()
    };

    let paths = AppPaths {
        config_file: temp.path().join("config.toml"),
        state_dir: temp.path().join("state"),
        cache_dir: temp.path().join("cache"),
        qqtui_state_dir: temp.path().join("qqtui-state"),
        qqtui_runtime_dir: temp.path().join("qqtui-run"),
    };
    paths.ensure_dirs().unwrap();
    let store = Store::open(&paths.state_dir.join("state.sqlite3")).unwrap();
    let bridge = BridgeClient::new(sock_path, Some("10001".into()));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    bridge.spawn_supervisor(shutdown_rx.clone());
    let engine = Arc::new(OneBotEngine::new(cfg, paths, store, bridge).unwrap());
    tokio::spawn(run_gateway(engine, shutdown_rx));

    // 4. Verify Reverse WS Handshake Headers & Lifecycle Event
    let hs_headers = tokio::time::timeout(Duration::from_secs(5), headers_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hs_headers.get("x-self-id").unwrap(), "10001");
    assert_eq!(hs_headers.get("x-client-role").unwrap(), "Universal");
    assert_eq!(
        hs_headers.get("authorization").unwrap(),
        "Bearer astrbot-secret"
    );

    let lifecycle = tokio::time::timeout(Duration::from_secs(5), incoming_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lifecycle["post_type"], "meta_event");
    assert_eq!(lifecycle["meta_event_type"], "lifecycle");
    assert_eq!(lifecycle["sub_type"], "connect");
    assert_eq!(lifecycle["self_id"], 10001);

    // 5. Push a rich group message (@bot + face + image) from mock bridge -> AstrBot
    bridge_push_tx
        .send(json!({
            "jsonrpc": "2.0",
            "method": "event",
            "params": {
                "epoch": "epoch-1",
                "seq": 2,
                "account": "10001",
                "kind": "messages",
                "messages": [{
                    "account": "10001",
                    "peer": { "chat_type": 2, "uid": "998877" },
                    "peer_uin": "998877",
                    "id": "77001",
                    "seq": "88",
                    "time": now_secs_str(),
                    "sender": "Alice群名片",
                    "sender_uid": "u_alice",
                    "sender_uin": "456789",
                    "sender_nick": "Alice",
                    "sender_card": "Alice群名片",
                    "is_self": false,
                    "text": "@佳代子Bot 看看这张图[微笑]",
                    "parts": [
                        { "type": "text", "text": "@佳代子Bot" },
                        { "type": "text", "text": " 看看这张图" },
                        { "type": "text", "text": "[微笑]" },
                        { "type": "attachment", "element_id": "el_img_1" }
                    ],
                    "mentions": [
                        { "part": 0, "all": false, "uid": "u_bot", "uin": "10001" }
                    ],
                    "faces": [
                        { "part": 2, "id": "14" }
                    ],
                    "attachments": [
                        {
                            "element_id": "el_img_1",
                            "kind": "image",
                            "name": "inbound.png",
                            "path": "",
                            "size": png_bytes.len().to_string(),
                            "width": 2,
                            "height": 3
                        }
                    ]
                }]
            }
        }))
        .unwrap();

    let msg_ev = tokio::time::timeout(Duration::from_secs(5), incoming_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(msg_ev["post_type"], "message");
    assert_eq!(msg_ev["message_type"], "group");
    assert_eq!(msg_ev["group_id"], 998877);
    assert_eq!(msg_ev["user_id"], 456789);
    let inbound_short_id = msg_ev["message_id"].as_i64().unwrap() as i32;
    assert!(inbound_short_id > 0);
    let segs = msg_ev["message"].as_array().unwrap();
    assert_eq!(segs[0], json!({ "type": "at", "data": { "qq": "10001" } }));
    assert_eq!(
        segs[1],
        json!({ "type": "text", "data": { "text": " 看看这张图" } })
    );
    assert_eq!(segs[2], json!({ "type": "face", "data": { "id": "14" } }));
    assert_eq!(segs[3]["type"], "image");
    assert!(
        segs[3]["data"]["file"]
            .as_str()
            .unwrap()
            .starts_with("base64://")
    );
    assert!(segs[3]["data"].get("url").is_none());

    // 6. AstrBot calls send_group_msg (reply + @ + base64 image) with integer echo
    let b64_img = format!("base64://{}", BASE64.encode(&png_bytes));
    commands_tx
        .send(json!({
            "action": "send_group_msg",
            "params": {
                "group_id": 998877,
                "message": [
                    { "type": "reply", "data": { "id": inbound_short_id.to_string() } },
                    { "type": "at", "data": { "qq": "456789" } },
                    { "type": "text", "data": { "text": " 收到！" } },
                    { "type": "image", "data": { "file": b64_img } }
                ]
            },
            "echo": 42
        }))
        .unwrap();

    let send_resp = tokio::time::timeout(Duration::from_secs(5), incoming_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(send_resp["status"], "ok");
    assert_eq!(send_resp["retcode"], 0);
    assert_eq!(send_resp["echo"], 42);
    assert!(send_resp["data"]["message_id"].as_i64().unwrap() > 0);

    // Check bridge received width=2, height=3 and reply_to="77001"
    {
        let calls = recorded_calls.lock().await;
        let (_, send_params) = calls.iter().rfind(|(m, _)| m == "messages.send").unwrap();
        assert_eq!(send_params["reply_to"], "77001");
        assert_eq!(send_params["attachments"][0]["width"], 2);
        assert_eq!(send_params["attachments"][0]["height"], 3);
        assert_eq!(send_params["segments"][0]["uid"], "u_alice");
    }

    // 6b. Verify 15-minute group member cache avoids redundant members.list IPC calls
    let before_member_calls = recorded_calls
        .lock()
        .await
        .iter()
        .filter(|(m, _)| m == "members.list")
        .count();
    for echo_id in ["m1", "m2"] {
        commands_tx
            .send(json!({
                "action": "get_group_member_info",
                "params": { "group_id": 998877, "user_id": 456789 },
                "echo": echo_id
            }))
            .unwrap();
        let resp = tokio::time::timeout(Duration::from_secs(5), incoming_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resp["status"], "ok");
        assert_eq!(resp["data"]["card"], "Alice群名片");
    }
    let after_cached_calls = recorded_calls
        .lock()
        .await
        .iter()
        .filter(|(m, _)| m == "members.list")
        .count();
    assert_eq!(after_cached_calls, before_member_calls);

    commands_tx
        .send(json!({
            "action": "get_group_member_info",
            "params": { "group_id": 998877, "user_id": 456789, "no_cache": true },
            "echo": "m_nocache"
        }))
        .unwrap();
    let refresh_resp = tokio::time::timeout(Duration::from_secs(5), incoming_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(refresh_resp["status"], "ok");
    let after_refresh_calls = recorded_calls
        .lock()
        .await
        .iter()
        .filter(|(m, _)| m == "members.list")
        .count();
    assert_eq!(after_refresh_calls, before_member_calls + 1);

    // 7. AstrBot calls send_group_forward_msg (folded card with senderShowName = "AstrBot")
    commands_tx
        .send(json!({
            "action": "send_group_forward_msg",
            "params": {
                "group_id": 998877,
                "messages": [
                    {
                        "type": "node",
                        "data": {
                            "name": "AstrBot",
                            "uin": "10001",
                            "content": [{ "type": "text", "data": { "text": "共找到 3 条结果" } }]
                        }
                    }
                ]
            },
            "echo": { "seq": 99 }
        }))
        .unwrap();

    let fwd_resp = tokio::time::timeout(Duration::from_secs(5), incoming_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fwd_resp["status"], "ok");
    assert_eq!(fwd_resp["echo"], json!({ "seq": 99 }));
    let fwd_card_id = fwd_resp["data"]["message_id"].as_i64().unwrap();
    assert!(fwd_card_id > 0);

    // 8. AstrBot calls get_forward_msg, get_msg, set_msg_emoji_like, delete_msg
    commands_tx
        .send(json!({
            "action": "get_forward_msg",
            "params": { "id": fwd_card_id.to_string() },
            "echo": "get-fwd"
        }))
        .unwrap();
    let get_fwd_resp = tokio::time::timeout(Duration::from_secs(5), incoming_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(get_fwd_resp["status"], "ok");
    assert_eq!(
        get_fwd_resp["data"]["messages"][0]["raw_message"],
        "共找到 3 条结果"
    );

    commands_tx
        .send(json!({
            "action": "get_msg",
            "params": { "message_id": inbound_short_id },
            "echo": "get-msg"
        }))
        .unwrap();
    let get_msg_resp = tokio::time::timeout(Duration::from_secs(5), incoming_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(get_msg_resp["status"], "ok");
    assert_eq!(get_msg_resp["data"]["raw_message"], "原始消息内容");

    commands_tx
        .send(json!({
            "action": "set_msg_emoji_like",
            "params": { "message_id": inbound_short_id, "emoji_id": "76", "set": true },
            "echo": "react"
        }))
        .unwrap();
    let react_resp = tokio::time::timeout(Duration::from_secs(5), incoming_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(react_resp["status"], "ok");

    // 9. Recall notice propagation
    bridge_push_tx
        .send(json!({
            "jsonrpc": "2.0",
            "method": "event",
            "params": {
                "epoch": "epoch-1",
                "seq": 3,
                "account": "10001",
                "kind": "messages",
                "messages": [{
                    "account": "10001",
                    "peer": { "chat_type": 2, "uid": "998877" },
                    "id": "77001",
                    "seq": "88",
                    "time": now_secs_str(),
                    "sender": "Alice群名片",
                    "sender_uid": "u_alice",
                    "sender_uin": "456789",
                    "recalled": true,
                    "revoke_operator_uid": "u_admin",
                    "text": "管理员撤回了一条消息"
                }]
            }
        }))
        .unwrap();

    let recall_ev = tokio::time::timeout(Duration::from_secs(5), incoming_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recall_ev["post_type"], "notice");
    assert_eq!(recall_ev["notice_type"], "group_recall");
    assert_eq!(recall_ev["group_id"], 998877);
    assert_eq!(recall_ev["user_id"], 456789);
    assert_eq!(recall_ev["operator_id"], 888888);
    assert_eq!(recall_ev["message_id"], inbound_short_id);

    let _ = shutdown_tx.send(true);
}

#[tokio::test]
async fn real_qqtui_native_cjs_bridge_interop() {
    let native_cjs = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join("qqtui/bridge/native.cjs");
    if !native_cjs.is_file() {
        return;
    }

    let temp = tempfile::tempdir().unwrap();
    let sock_path = temp.path().join("real-native.sock");
    let state_dir = temp.path().join("bridge-state");
    std::fs::create_dir_all(&state_dir).unwrap();

    let script = format!(
        r#"
        const {{ NativeBridge }} = require({native_cjs:?});
        const b = new NativeBridge({sock:?}, {{ stateDir: {state:?}, qqVersion: '3.2.36-55123' }});
        b.account = '10001';
        b.selfUid = 'u_bot';
        b.phase = 'ready';
        b.presentation.speech = async () => ({{ state: 'allowed', scope: 'none', reason: '', until: null }});
        b.recent = {{
          addKernelRecentContactListener: () => {{}},
          removeKernelRecentContactListener: () => {{}},
        }};
        b.session = {{
          getMSFService: () => ({{ getServerTime: () => '1700000000' }}),
          getGroupService: () => ({{
            addKernelGroupListener: () => {{}},
            removeKernelGroupListener: () => {{}},
            getGroupMemberCache: async () => ({{ infos: new Map() }}),
          }}),
          getUixConvertService: () => ({{
            getUid: async (uins) => ({{ uidInfo: new Map(uins.map((u) => [u, 'u_' + u])) }}),
            getUin: async (uids) => ({{ uinInfo: new Map(uids.map((u) => [u, u.replace(/^u_/, '')])) }}),
          }}),
          getProfileService: () => ({{
            addKernelProfileListener: () => {{}},
            removeKernelProfileListener: () => {{}},
            getCoreAndBaseInfo: async (_store, uids) => new Map(
              uids.map((uid) => [
                uid,
                uid === 'u_bot'
                  ? {{ coreInfo: {{ uin: '10001', nick: 'RealBridgeBot' }}, baseInfo: {{}} }}
                  : {{ coreInfo: {{ uin: uid.replace(/^u_/, ''), nick: 'User_' + uid }}, baseInfo: {{}} }},
              ])
            ),
          }}),
        }};
        b.msg = {{
          addKernelMsgListener: () => {{}},
          removeKernelMsgListener: () => {{}},
          generateMsgUniqueId: () => '90001',
          getMsgsByMsgId: async (_peer, ids) => ({{
            result: 0,
            msgList: ids.map((msgId) => ({{
              msgId: String(msgId),
              sendNickName: 'RealBridgeBot',
            }})),
          }}),
          sendMsg: async (_zero, target) => {{
            setImmediate(() => b.messages([{{
              msgId: '90002',
              guildId: target.guildId,
              peerUid: target.peerUid,
              chatType: target.chatType,
              senderUin: '10001',
              senderUid: 'u_bot',
              sendStatus: 2,
              elements: [{{ textElement: {{ content: 'ok' }} }}]
            }}]));
            return {{ result: 0 }};
          }},
          multiForwardMsgWithComment: async (infos, _from, target) => {{
            setImmediate(() => b.messages([{{
              msgId: '90099',
              guildId: target.guildId,
              peerUid: target.peerUid,
              chatType: target.chatType,
              senderUin: '10001',
              senderUid: 'u_bot',
              sendStatus: 2,
              elements: [{{
                multiForwardMsgElement: {{
                  resId: 'res_real_1',
                  xmlContent: '<msg><item><title>群聊的聊天记录</title><summary>查看' + infos.length + '条转发消息</summary></item></msg>'
                }}
              }}]
            }}]));
            return {{ result: 0 }};
          }},
        }};
        b.listen();
        setInterval(() => {{}}, 1000);
        "#,
        native_cjs = native_cjs,
        sock = sock_path,
        state = state_dir,
    );

    let mut child = tokio::process::Command::new("node")
        .arg("-e")
        .arg(&script)
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    for _ in 0..50 {
        if sock_path.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(sock_path.exists(), "real native.cjs did not open socket");

    let client = BridgeClient::new(sock_path, Some("10001".into()));
    let snap = client.connect_once().await.unwrap();
    assert_eq!(snap.account, "10001");
    assert_eq!(snap.self_uid, "u_bot");
    assert_eq!(snap.self_nick, "RealBridgeBot");
    assert!(snap.capabilities.iter().any(|c| c == "identity_metadata"));
    assert!(snap.capabilities.iter().any(|c| c == "profiles_resolve"));
    assert!(snap.capabilities.iter().any(|c| c == "multi_relay"));

    let resolved: qqtui_onebot::bridge::ResolvedProfiles = client
        .call("profiles.resolve", json!({ "uins": ["555666"] }))
        .await
        .unwrap();
    assert_eq!(
        resolved.uin_to_uid.get("555666").map(String::as_str),
        Some("u_555666")
    );

    let confirmed_id = client
        .send_and_confirm(
            &qqtui_onebot::bridge::Peer {
                chat_type: 1,
                uid: "u_555666".into(),
            },
            None,
            vec![qqtui_onebot::bridge::OutgoingSegment {
                text: "hello real bridge".into(),
                all: None,
                uid: None,
                uin: None,
            }],
            vec![],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(confirmed_id, "90002");

    let forward_id = client
        .relay_merged_and_confirm(
            &qqtui_onebot::bridge::Peer {
                chat_type: 1,
                uid: "u_bot".into(),
            },
            &qqtui_onebot::bridge::Peer {
                chat_type: 2,
                uid: "998877".into(),
            },
            vec!["90002".into()],
            vec!["AstrBot".into()],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(forward_id, "90099");

    let _ = child.kill().await;
}

#[tokio::test]
async fn supervisor_auto_login_recovers_and_stays_online() {
    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("auto-login.sock");
    let active_file = dir.path().join("active-account.json");
    std::fs::write(&active_file, r#"{"account":"811922443"}"#).unwrap();

    let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
    let logged_in = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let logged_in_server = logged_in.clone();

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let flag = logged_in_server.clone();
            tokio::spawn(async move {
                use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
                let (reader, mut writer) = stream.into_split();
                let mut lines = BufReader::new(reader).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let req: serde_json::Value = serde_json::from_str(&line).unwrap();
                    let id = req["id"].as_u64().unwrap();
                    let method = req["method"].as_str().unwrap();
                    let is_ready = flag.load(std::sync::atomic::Ordering::Acquire);
                    let result = match method {
                        "host.status" | "events.subscribe" => {
                            if is_ready {
                                json!({
                                    "protocol_version": 2,
                                    "phase": "ready",
                                    "account": "811922443",
                                    "self_uid": "u_bot",
                                    "epoch": "ep-ready",
                                    "seq": 10,
                                    "qq_version": "3.2.36-55123",
                                    "errors": [],
                                    "capabilities": ["identity_metadata", "profiles_resolve"]
                                })
                            } else {
                                json!({
                                    "protocol_version": 2,
                                    "phase": "login",
                                    "account": "",
                                    "self_uid": "",
                                    "epoch": "ep-login",
                                    "seq": 1,
                                    "qq_version": "3.2.36-55123",
                                    "errors": [],
                                    "capabilities": ["desktop_viewer"]
                                })
                            }
                        }
                        "host.login" => {
                            // Emit a login status notification on this probing connection right before switching to ready
                            let stale_ev = json!({
                                "jsonrpc": "2.0",
                                "method": "event",
                                "params": {
                                    "epoch": "ep-login",
                                    "seq": 2,
                                    "account": "",
                                    "kind": "status",
                                    "status": {
                                        "protocol_version": 2,
                                        "phase": "login",
                                        "account": "",
                                        "self_uid": "",
                                        "epoch": "ep-login",
                                        "seq": 2,
                                        "qq_version": "3.2.36-55123",
                                        "errors": [],
                                        "capabilities": ["desktop_viewer"]
                                    }
                                }
                            });
                            let _ = writer.write_all(format!("{stale_ev}\n").as_bytes()).await;
                            flag.store(true, std::sync::atomic::Ordering::Release);
                            json!({ "attempted": true })
                        }
                        "profiles.info" => json!({
                            "uid": "u_bot",
                            "uin": "811922443",
                            "nick": "EnsembleBot",
                            "remark": "",
                            "signature": ""
                        }),
                        _ => json!({}),
                    };
                    let resp = json!({ "jsonrpc": "2.0", "id": id, "result": result });
                    if writer
                        .write_all(format!("{resp}\n").as_bytes())
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            });
        }
    });

    let client = BridgeClient::new(sock_path, None).with_active_account_file(active_file);
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    client.spawn_supervisor(shutdown_rx);

    let mut connected = false;
    for _ in 0..50 {
        let snap = client.snapshot().await;
        if snap.online && snap.account == "811922443" {
            connected = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        connected,
        "supervisor did not recover to ready after host.login"
    );

    // Wait past the supervisor event-pump tick to verify stale login event never flips online back to false
    tokio::time::sleep(Duration::from_millis(300)).await;
    let snap = client.snapshot().await;
    assert!(
        snap.online,
        "stale status event flipped session.online back to false!"
    );
    assert_eq!(snap.account, "811922443");

    let _ = shutdown_tx.send(true);
}
