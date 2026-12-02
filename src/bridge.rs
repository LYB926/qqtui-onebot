use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixStream, unix::OwnedWriteHalf},
    sync::{Mutex, RwLock, broadcast, oneshot},
};

const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq, Hash)]
pub struct Peer {
    pub chat_type: u32,
    pub uid: String,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct HostStatus {
    #[serde(default)]
    pub protocol_version: u32,
    pub phase: String,
    pub account: String,
    #[serde(default)]
    pub self_uid: String,
    pub epoch: String,
    pub seq: u64,
    #[serde(default)]
    pub qq_version: String,
    #[serde(default)]
    pub errors: Vec<String>,
    #[serde(default)]
    pub capabilities: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MessagePart {
    Text { text: String },
    Attachment { element_id: String },
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct MentionMeta {
    pub part: usize,
    #[serde(default)]
    pub all: bool,
    #[serde(default)]
    pub uid: String,
    #[serde(default)]
    pub uin: String,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct FaceMeta {
    pub part: usize,
    pub id: String,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct PokeMeta {
    #[serde(default)]
    pub actor_uid: String,
    #[serde(default)]
    pub actor_uin: String,
    #[serde(default)]
    pub target_uid: String,
    #[serde(default)]
    pub target_uin: String,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Attachment {
    #[serde(default)]
    pub element_id: String,
    pub kind: String,
    pub name: String,
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub size: String,
    #[serde(default)]
    pub width: u32,
    #[serde(default)]
    pub height: u32,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct BridgeMessage {
    pub account: String,
    pub peer: Peer,
    #[serde(default)]
    pub peer_uin: String,
    pub id: String,
    #[serde(default)]
    pub seq: String,
    #[serde(default)]
    pub time: String,
    pub sender: String,
    pub sender_uid: String,
    #[serde(default)]
    pub sender_uin: String,
    #[serde(default)]
    pub sender_nick: String,
    #[serde(default)]
    pub sender_card: String,
    #[serde(default)]
    pub is_self: bool,
    pub text: String,
    #[serde(default)]
    pub parts: Vec<MessagePart>,
    #[serde(default)]
    pub card_parts: Vec<usize>,
    #[serde(default)]
    pub mentions: Vec<MentionMeta>,
    #[serde(default)]
    pub faces: Vec<FaceMeta>,
    #[serde(default)]
    pub poke: Option<PokeMeta>,
    #[serde(default)]
    pub forward: Option<String>,
    #[serde(default)]
    pub forward_path: Vec<String>,
    #[serde(default)]
    pub system_notice: bool,
    #[serde(default)]
    pub reaction_notice: Option<String>,
    #[serde(default)]
    pub attachments: Vec<Attachment>,
    pub reply_to: Option<String>,
    #[serde(default)]
    pub reply_seq: Option<String>,
    #[serde(default)]
    pub revoke_operator_uid: String,
    #[serde(default)]
    pub send_status: i32,
    #[serde(default)]
    pub correlation: String,
    #[serde(default)]
    pub recalled: bool,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Receipt {
    pub request_id: String,
    #[serde(default)]
    pub account: String,
    #[serde(default)]
    pub peer: Peer,
    #[serde(default)]
    pub native_id: String,
    #[serde(default)]
    pub message_id: String,
    pub state: String,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct BridgeEvent {
    pub epoch: String,
    pub seq: u64,
    pub account: String,
    pub kind: String,
    #[serde(default)]
    pub messages: Vec<BridgeMessage>,
    pub receipt: Option<Receipt>,
    pub status: Option<HostStatus>,
    pub peer: Option<Peer>,
    pub msg_seq: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct ResolvedProfiles {
    #[serde(default)]
    pub uin_to_uid: HashMap<String, String>,
    #[serde(default)]
    pub uid_to_uin: HashMap<String, String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct ProfileInfo {
    pub uid: String,
    pub uin: String,
    pub nick: String,
    pub remark: String,
    pub signature: String,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct ContactItem {
    pub peer: Peer,
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub uin: String,
    #[serde(default)]
    pub nick: String,
    #[serde(default)]
    pub remark: String,
    #[serde(default)]
    pub member_count: String,
    #[serde(default)]
    pub max_member_count: String,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct MemberItem {
    pub uid: String,
    pub uin: String,
    pub name: String,
    #[serde(default)]
    pub nick: String,
    #[serde(default)]
    pub card: String,
    #[serde(default)]
    pub role: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub join_time: String,
    #[serde(default)]
    pub last_sent_time: String,
    #[serde(default)]
    pub shut_up_timestamp: String,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct GroupInfo {
    pub code: String,
    pub name: String,
    pub remark: String,
    pub description: String,
    pub members: String,
    pub capacity: String,
    pub owner: String,
    pub role: String,
    pub speech: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ResolvedMedia {
    pub path: String,
    pub warning: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct OutgoingSegment {
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub all: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uin: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct OutgoingAttachment {
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub width: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub height: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub element_id: Option<String>,
}

type PendingMap = Arc<std::sync::Mutex<HashMap<u64, oneshot::Sender<Result<Value>>>>>;

struct RawRpcConnection {
    alive: Arc<AtomicBool>,
    writer: Arc<Mutex<OwnedWriteHalf>>,
    pending: PendingMap,
    next_id: AtomicU64,
}

impl RawRpcConnection {
    async fn connect(
        socket_path: &Path,
        events_tx: broadcast::Sender<BridgeEvent>,
    ) -> Result<Arc<Self>> {
        let stream = UnixStream::connect(socket_path)
            .await
            .with_context(|| format!("连接 qqtui 宿主失败：{}", socket_path.display()))?;
        let (reader, writer) = stream.into_split();
        let pending: PendingMap = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let alive = Arc::new(AtomicBool::new(true));

        let conn = Arc::new(Self {
            alive: alive.clone(),
            writer: Arc::new(Mutex::new(writer)),
            pending: pending.clone(),
            next_id: AtomicU64::new(1),
        });

        tokio::spawn(async move {
            let mut reader = BufReader::new(reader);
            let disconnect_reason = loop {
                let mut frame = Vec::new();
                let mut limited = (&mut reader).take((MAX_FRAME_BYTES + 1) as u64);
                match limited.read_until(b'\n', &mut frame).await {
                    Ok(0) => break "qqtui 宿主已断开连接".to_owned(),
                    Ok(_) if frame.len() > MAX_FRAME_BYTES => {
                        break "桥接帧超过 8 MiB 限制".to_owned();
                    }
                    Err(e) => break format!("读取桥接流出错：{e}"),
                    Ok(_) => {}
                }
                let val: Value = match serde_json::from_slice(&frame) {
                    Ok(v) => v,
                    Err(e) => break format!("解析桥接 JSON 失败：{e}"),
                };
                if let Some(id) = val.get("id").and_then(Value::as_u64) {
                    if let Some(tx) = pending.lock().unwrap().remove(&id) {
                        let res = if let Some(err) = val.get("error") {
                            Err(anyhow!(
                                "{}",
                                err.get("message")
                                    .and_then(Value::as_str)
                                    .unwrap_or("QQ 桥接调用失败")
                            ))
                        } else {
                            Ok(val.get("result").cloned().unwrap_or(Value::Null))
                        };
                        let _ = tx.send(res);
                    }
                } else if val.get("method").and_then(Value::as_str) == Some("event")
                    && let Some(params) = val.get("params")
                {
                    match serde_json::from_value::<BridgeEvent>(params.clone()) {
                        Ok(ev) => {
                            let _ = events_tx.send(ev);
                        }
                        Err(e) => {
                            tracing::warn!("忽略无法解析的桥接事件：{e}");
                        }
                    }
                }
            };

            alive.store(false, Ordering::Release);
            for (_, tx) in pending.lock().unwrap().drain() {
                let _ = tx.send(Err(anyhow!(disconnect_reason.clone())));
            }
            tracing::warn!("桥接连接断开：{disconnect_reason}");
        });

        Ok(conn)
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }

    async fn close(&self) {
        self.alive.store(false, Ordering::Release);
        let mut writer = self.writer.lock().await;
        let _ = writer.shutdown().await;
    }

    async fn call<T: DeserializeOwned>(&self, method: &str, params: Value) -> Result<T> {
        if !self.is_alive() {
            bail!("qqtui 桥接连接已关闭");
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut payload = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))?;
        payload.push(b'\n');
        anyhow::ensure!(payload.len() <= MAX_FRAME_BYTES, "RPC 请求超过 8 MiB 上限");

        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id, tx);

        let timeout_secs = if matches!(method, "media.resolve" | "files.download") {
            125
        } else {
            25
        };

        let result = tokio::time::timeout(Duration::from_secs(timeout_secs), async {
            let mut writer = self.writer.lock().await;
            if !self.is_alive() {
                bail!("qqtui 桥接连接已关闭");
            }
            writer.write_all(&payload).await?;
            drop(writer);
            rx.await.context("等待桥接响应时连接关闭")?
        })
        .await;

        match result {
            Ok(Ok(value)) => {
                serde_json::from_value(value).with_context(|| format!("反序列化 {method} 响应失败"))
            }
            Ok(Err(err)) => Err(err),
            Err(_) => {
                self.pending.lock().unwrap().remove(&id);
                bail!("调用 {method} 超时（{timeout_secs}s）")
            }
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct SessionSnapshot {
    pub online: bool,
    pub account: String,
    pub self_uid: String,
    pub self_nick: String,
    pub epoch: String,
    pub seq: u64,
    pub qq_version: String,
    pub capabilities: Vec<String>,
}

#[derive(Clone)]
pub struct BridgeClient {
    socket_path: PathBuf,
    expected_account: Option<String>,
    active_account_file: Option<PathBuf>,
    conn: Arc<RwLock<Option<Arc<RawRpcConnection>>>>,
    session: Arc<RwLock<SessionSnapshot>>,
    events_tx: broadcast::Sender<BridgeEvent>,
}

pub async fn probe_status(socket_path: &Path) -> Result<HostStatus> {
    let (tx, _) = broadcast::channel(8);
    let conn = RawRpcConnection::connect(socket_path, tx).await?;
    conn.call("host.status", json!({})).await
}

impl BridgeClient {
    pub fn new(socket_path: PathBuf, expected_account: Option<String>) -> Self {
        let (events_tx, _) = broadcast::channel(512);
        Self {
            socket_path,
            expected_account,
            active_account_file: None,
            conn: Arc::new(RwLock::new(None)),
            session: Arc::new(RwLock::new(SessionSnapshot::default())),
            events_tx,
        }
    }

    pub fn with_active_account_file(mut self, path: PathBuf) -> Self {
        self.active_account_file = Some(path);
        self
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<BridgeEvent> {
        self.events_tx.subscribe()
    }

    pub async fn snapshot(&self) -> SessionSnapshot {
        self.session.read().await.clone()
    }

    pub async fn connect_once(&self) -> Result<SessionSnapshot> {
        let conn = RawRpcConnection::connect(&self.socket_path, self.events_tx.clone()).await?;
        let pre_status: HostStatus = match conn.call("host.status", json!({})).await {
            Ok(st) => st,
            Err(err) => {
                conn.close().await;
                return Err(err);
            }
        };
        if pre_status.protocol_version != 2 {
            conn.close().await;
            bail!(
                "桥接协议版本不兼容：期望 2，实际 {}",
                pre_status.protocol_version
            );
        }
        if pre_status.phase != "ready" {
            if pre_status.phase == "login"
                && let Some(acc) = self.resolve_auto_login_account()
                && let Ok(res) = conn
                    .call::<Value>("host.login", json!({ "account": acc }))
                    .await
                && res.get("attempted").and_then(Value::as_bool) == Some(true)
            {
                tracing::info!(account = %acc, "已触发 QQ 宿主快捷自动登录");
            }
            conn.close().await;
            bail!(
                "qqtui 宿主当前状态为 `{}`（请先完成 QQ 登录或运行 `qqtui backend view`）",
                pre_status.phase
            );
        }

        let status: HostStatus = match conn.call("events.subscribe", json!({})).await {
            Ok(st) => st,
            Err(err) => {
                conn.close().await;
                return Err(err);
            }
        };
        if status.phase != "ready" {
            conn.close().await;
            bail!(
                "qqtui 宿主当前状态为 `{}`（请先完成 QQ 登录或运行 `qqtui backend view`）",
                status.phase
            );
        }
        if let Some(expected) = &self.expected_account
            && !expected.is_empty()
            && &status.account != expected
        {
            conn.close().await;
            bail!(
                "桥接宿主当前登录账号 `{}` 与配置的期望账号 `{}` 不一致",
                status.account,
                expected
            );
        }
        if !status.capabilities.iter().any(|c| c == "identity_metadata") {
            conn.close().await;
            bail!(
                "当前运行的 qqtui-host 缺少 `identity_metadata` 能力，请使用包含通用身份协议补丁的 qqtui 版本重启宿主"
            );
        }

        let mut self_uid = status.self_uid.clone();
        let mut self_nick = status.account.clone();
        if self_uid.is_empty()
            && status.capabilities.iter().any(|c| c == "profiles_resolve")
            && let Ok(resolved) = conn
                .call::<ResolvedProfiles>(
                    "profiles.resolve",
                    json!({ "account": status.account, "uins": [status.account] }),
                )
                .await
            && let Some(uid) = resolved.uin_to_uid.get(&status.account)
        {
            self_uid = uid.clone();
        }
        if !self_uid.is_empty()
            && let Ok(profile) = conn
                .call::<ProfileInfo>(
                    "profiles.info",
                    json!({ "account": status.account, "uid": self_uid }),
                )
                .await
            && !profile.nick.is_empty()
        {
            self_nick = profile.nick;
        }

        let snap = SessionSnapshot {
            online: true,
            account: status.account,
            self_uid,
            self_nick,
            epoch: status.epoch,
            seq: status.seq,
            qq_version: status.qq_version,
            capabilities: status.capabilities,
        };
        if let Some(old) = self.conn.write().await.replace(conn) {
            old.close().await;
        }
        *self.session.write().await = snap.clone();
        Ok(snap)
    }

    fn resolve_auto_login_account(&self) -> Option<String> {
        if let Some(acc) = &self.expected_account
            && !acc.is_empty()
            && acc != "default"
        {
            return Some(acc.clone());
        }
        let file = self.active_account_file.as_ref()?;
        let bytes = std::fs::read(file).ok()?;
        let val = serde_json::from_slice::<Value>(&bytes).ok()?;
        val.get("account")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    }

    pub fn spawn_supervisor(&self, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        let client = self.clone();
        tokio::spawn(async move {
            let mut events = client.subscribe_events();
            loop {
                if *shutdown.borrow() {
                    break;
                }
                let snap = client.session.read().await.clone();
                let conn_alive = client
                    .conn
                    .read()
                    .await
                    .as_ref()
                    .is_some_and(|c| c.is_alive());
                let healthy = conn_alive && snap.online && !snap.account.is_empty();

                if !healthy {
                    if let Some(old) = client.conn.write().await.take() {
                        old.close().await;
                    }
                    {
                        let mut s = client.session.write().await;
                        s.online = false;
                    }
                    events = client.subscribe_events();
                    match client.connect_once().await {
                        Ok(snap) => {
                            tracing::info!(
                                account = %snap.account,
                                qq_version = %snap.qq_version,
                                "已连接 qqtui-host 桥接服务"
                            );
                        }
                        Err(err) => {
                            tracing::warn!("等待 qqtui-host 就绪：{err}");
                            tokio::select! {
                                _ = shutdown.changed() => break,
                                _ = tokio::time::sleep(Duration::from_secs(3)) => continue,
                            }
                        }
                    }
                }

                tokio::select! {
                    _ = shutdown.changed() => break,
                    ev = events.recv() => {
                        if let Ok(BridgeEvent { seq: ev_seq, kind, status: Some(st), .. }) = ev
                            && kind == "status"
                        {
                            let mut session = client.session.write().await;
                            if st.epoch == session.epoch && ev_seq < session.seq {
                                continue;
                            }
                            session.online = st.phase == "ready";
                            if !st.account.is_empty() {
                                session.account = st.account;
                            }
                            if !st.self_uid.is_empty() {
                                session.self_uid = st.self_uid;
                            }
                            session.epoch = st.epoch;
                            session.seq = st.seq.max(ev_seq);
                            session.capabilities = st.capabilities;
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                }
            }
        });
    }

    async fn active_conn(&self) -> Result<(Arc<RawRpcConnection>, SessionSnapshot)> {
        let snap = self.session.read().await.clone();
        let conn = self
            .conn
            .read()
            .await
            .clone()
            .filter(|c| c.is_alive())
            .context("尚未连接到 qqtui-host")?;
        if !snap.online || snap.account.is_empty() {
            bail!("QQ 当前不在线");
        }
        Ok((conn, snap))
    }

    pub async fn call<T: DeserializeOwned>(&self, method: &str, mut params: Value) -> Result<T> {
        let (conn, snap) = self.active_conn().await?;
        if let Some(obj) = params.as_object_mut() {
            obj.entry("account".to_owned())
                .or_insert_with(|| Value::String(snap.account));
        }
        conn.call(method, params).await
    }

    pub async fn call_mutating<T: DeserializeOwned>(
        &self,
        method: &str,
        mut params: Value,
    ) -> Result<T> {
        let (conn, snap) = self.active_conn().await?;
        if let Some(obj) = params.as_object_mut() {
            obj.entry("account".to_owned())
                .or_insert_with(|| Value::String(snap.account));
            obj.entry("epoch".to_owned())
                .or_insert_with(|| Value::String(snap.epoch));
        }
        conn.call(method, params).await
    }

    pub async fn send_and_confirm(
        &self,
        peer: &Peer,
        reply_to: Option<String>,
        segments: Vec<OutgoingSegment>,
        attachments: Vec<OutgoingAttachment>,
        timeout: Duration,
    ) -> Result<String> {
        let (conn, snap) = self.active_conn().await?;
        let request_id = uuid::Uuid::new_v4().to_string();
        let mut events = self.subscribe_events();

        let fallback_text: String = segments.iter().map(|s| s.text.as_str()).collect();
        let receipt: Receipt = conn
            .call(
                "messages.send",
                json!({
                    "account": snap.account,
                    "epoch": snap.epoch,
                    "peer": peer,
                    "request_id": request_id,
                    "text": fallback_text,
                    "segments": segments,
                    "reply_to": reply_to,
                    "attachments": attachments,
                }),
            )
            .await?;

        if receipt.state == "failed" {
            bail!(
                "发送消息失败：{}",
                receipt.error.unwrap_or_else(|| "原生接口拒绝".into())
            );
        }
        if receipt.state == "confirmed"
            && !receipt.message_id.is_empty()
            && receipt.message_id != "0"
        {
            return Ok(receipt.message_id);
        }

        let wait_result = tokio::time::timeout(timeout, async {
            loop {
                match events.recv().await {
                    Ok(ev) if ev.kind == "send.updated" => {
                        if let Some(r) = ev.receipt
                            && r.request_id == request_id
                        {
                            if r.state == "confirmed"
                                && !r.message_id.is_empty()
                                && r.message_id != "0"
                            {
                                return Ok(r.message_id);
                            }
                            if r.state == "failed" {
                                bail!(
                                    "发送消息失败：{}",
                                    r.error.unwrap_or_else(|| "QQ 原生发送失败".into())
                                );
                            }
                        }
                    }
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => {
                        bail!("等待发送确认时事件流已关闭")
                    }
                }
            }
        })
        .await;

        match wait_result {
            Ok(res) => res,
            Err(_) => {
                let checked: Receipt = conn
                    .call(
                        "messages.receipt",
                        json!({
                            "account": snap.account,
                            "peer": peer,
                            "request_id": request_id,
                            "native_id": receipt.native_id,
                            "message_id": receipt.message_id,
                        }),
                    )
                    .await?;
                if checked.state == "confirmed"
                    && !checked.message_id.is_empty()
                    && checked.message_id != "0"
                {
                    Ok(checked.message_id)
                } else if checked.state == "failed" {
                    bail!(
                        "发送消息失败：{}",
                        checked.error.unwrap_or_else(|| "QQ 原生发送失败".into())
                    )
                } else if !checked.message_id.is_empty() && checked.message_id != "0" {
                    Ok(checked.message_id)
                } else {
                    bail!("等待 QQ 消息发送确认超时")
                }
            }
        }
    }

    pub async fn relay_merged_and_confirm(
        &self,
        source_peer: &Peer,
        target_peer: &Peer,
        ids: Vec<String>,
        names: Vec<String>,
        timeout: Duration,
    ) -> Result<String> {
        let (conn, snap) = self.active_conn().await?;
        let mut events = self.subscribe_events();

        let _: Value = conn
            .call(
                "messages.relay",
                json!({
                    "account": snap.account,
                    "epoch": snap.epoch,
                    "peer": source_peer,
                    "ids": ids,
                    "merge": true,
                    "names": names,
                    "target": target_peer,
                }),
            )
            .await?;

        let found = tokio::time::timeout(timeout, async {
            loop {
                match events.recv().await {
                    Ok(ev) if ev.kind == "messages" => {
                        for m in ev.messages {
                            if m.is_self
                                && m.peer == *target_peer
                                && m.forward.is_some()
                                && !m.id.is_empty()
                                && m.id != "0"
                            {
                                return Ok::<String, anyhow::Error>(m.id);
                            }
                        }
                    }
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => {
                        bail!("等待合并转发回执时连接已关闭")
                    }
                }
            }
        })
        .await;

        match found {
            Ok(Ok(id)) => Ok(id),
            _ => {
                // Fallback: inspect latest messages in target conversation
                #[derive(Deserialize)]
                struct HistoryResp {
                    messages: Vec<BridgeMessage>,
                }
                let hist: HistoryResp = conn
                    .call(
                        "messages.history",
                        json!({
                            "account": snap.account,
                            "peer": target_peer,
                            "limit": 5,
                        }),
                    )
                    .await?;
                if let Some(card) = hist
                    .messages
                    .into_iter()
                    .rev()
                    .find(|m| m.is_self && m.forward.is_some() && !m.id.is_empty())
                {
                    Ok(card.id)
                } else {
                    bail!("合并转发已提交，但未能定位生成的转发卡片 ID")
                }
            }
        }
    }
}
