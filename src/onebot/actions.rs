use crate::{
    bridge::{
        BridgeMessage, ContactItem, GroupInfo, MemberItem, OutgoingAttachment, OutgoingSegment,
        Peer, ProfileInfo,
    },
    onebot::{
        OneBotEngine,
        cqcode::parse_message_input,
        media::{PreparedFile, probe_image_dimensions},
        types::{ActionRequest, ActionResponse, Ob11Segment, param_bool, param_i32, param_str},
    },
};
use anyhow::{Context, Result, anyhow, bail};
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;

#[derive(Clone, Copy)]
enum TargetMode {
    Auto,
    Private,
    Group,
}

impl OneBotEngine {
    pub async fn execute_action(&self, req: ActionRequest) -> ActionResponse {
        let echo = req.echo.clone();
        let action = req.action.trim().trim_start_matches('.');
        match self.dispatch_action(action, &req.params).await {
            Ok(data) => ActionResponse::ok(data, echo),
            Err(ActionError::BadRequest(msg)) => ActionResponse::err(1400, msg, echo),
            Err(ActionError::Unsupported(msg)) => ActionResponse::err(1404, msg, echo),
            Err(ActionError::Internal(err)) => ActionResponse::err(1200, err.to_string(), echo),
        }
    }

    async fn dispatch_action(
        &self,
        action: &str,
        p: &Value,
    ) -> std::result::Result<Value, ActionError> {
        match action {
            "get_login_info" => {
                let snap = self.bridge.snapshot().await;
                if !snap.online || snap.account.is_empty() {
                    return Err(ActionError::Internal(anyhow!("QQ 当前未在线")));
                }
                Ok(json!({
                    "user_id": snap.account.parse::<i64>().unwrap_or(0),
                    "nickname": snap.self_nick,
                }))
            }
            "get_status" => {
                let snap = self.bridge.snapshot().await;
                Ok(json!({
                    "online": snap.online,
                    "good": snap.online,
                }))
            }
            "get_version_info" => Ok(json!({
                "app_name": "qqtui-onebot",
                "app_version": env!("CARGO_PKG_VERSION"),
                "protocol_version": "v11",
            })),
            "can_send_image" | "can_send_record" => Ok(json!({ "yes": true })),
            "clean_cache" => Ok(json!({})),

            "send_private_msg" => self.action_send_msg(p, TargetMode::Private).await,
            "send_group_msg" => self.action_send_msg(p, TargetMode::Group).await,
            "send_msg" => self.action_send_msg(p, TargetMode::Auto).await,

            "send_forward_msg" => self.action_send_forward_msg(p, TargetMode::Auto).await,
            "send_private_forward_msg" => {
                self.action_send_forward_msg(p, TargetMode::Private).await
            }
            "send_group_forward_msg" => self.action_send_forward_msg(p, TargetMode::Group).await,

            "delete_msg" => self.action_delete_msg(p).await,
            "get_msg" => self.action_get_msg(p).await,
            "get_forward_msg" => self.action_get_forward_msg(p).await,
            "set_msg_emoji_like" => self.action_set_emoji_like(p).await,

            "mark_msg_as_read" | "mark_group_msg_as_read" | "mark_private_msg_as_read" => {
                self.action_mark_read(action, p).await
            }

            "get_stranger_info" => self.action_get_stranger_info(p).await,
            "get_friend_list" => self.action_get_friend_list().await,
            "get_group_list" => self.action_get_group_list().await,
            "get_group_info" => self.action_get_group_info(p).await,
            "get_group_member_list" => self.action_get_group_member_list(p).await,
            "get_group_member_info" => self.action_get_group_member_info(p).await,

            "get_group_msg_history" => self.action_get_msg_history(p, TargetMode::Group).await,
            "get_friend_msg_history" => self.action_get_msg_history(p, TargetMode::Private).await,

            "get_image" | "get_file" | "get_record" => self.action_get_media(p).await,

            other => Err(ActionError::Unsupported(format!(
                "当前安全模式暂未支持的 OneBot API：{other}"
            ))),
        }
    }

    async fn resolve_target_peer(
        &self,
        p: &Value,
        mode: TargetMode,
    ) -> std::result::Result<Peer, ActionError> {
        let snap = self.bridge.snapshot().await;
        if !snap.online || snap.account.is_empty() {
            return Err(ActionError::Internal(anyhow!("QQ 当前不在线")));
        }
        let effective = match mode {
            TargetMode::Auto => match param_str(p, "message_type").as_deref() {
                Some("group") => TargetMode::Group,
                Some("private") => TargetMode::Private,
                _ if param_str(p, "group_id").is_some() => TargetMode::Group,
                _ => TargetMode::Private,
            },
            explicit => explicit,
        };

        match effective {
            TargetMode::Group => {
                let group_id = param_str(p, "group_id")
                    .ok_or_else(|| ActionError::BadRequest("缺少 group_id 参数".into()))?;
                crate::config::validate_uin(&group_id)
                    .map_err(|e| ActionError::BadRequest(e.to_string()))?;
                Ok(Peer {
                    chat_type: 2,
                    uid: group_id,
                })
            }
            TargetMode::Private | TargetMode::Auto => {
                let user_id = param_str(p, "user_id").ok_or_else(|| {
                    ActionError::BadRequest("缺少 user_id 或 group_id 参数".into())
                })?;
                let uid = self
                    .resolve_uid_for_uin(&snap.account, &user_id)
                    .await
                    .map_err(ActionError::Internal)?;
                Ok(Peer { chat_type: 1, uid })
            }
        }
    }

    async fn action_send_msg(
        &self,
        p: &Value,
        mode: TargetMode,
    ) -> std::result::Result<Value, ActionError> {
        let peer = self.resolve_target_peer(p, mode).await?;
        let auto_escape = param_bool(p, "auto_escape").unwrap_or(false);
        let msg_val = p
            .get("message")
            .or_else(|| p.get("messages"))
            .ok_or_else(|| ActionError::BadRequest("缺少 message 参数".into()))?;
        let segments = parse_message_input(msg_val, auto_escape)
            .map_err(|e| ActionError::BadRequest(e.to_string()))?;
        if segments.is_empty() {
            return Err(ActionError::BadRequest("消息内容不能为空".into()));
        }

        if segments.iter().any(|s| s.kind == "node") {
            return self.send_forward_nodes(&peer, &segments).await;
        }

        let snap = self.bridge.snapshot().await;
        let native_id = self
            .send_segments_to_peer(&snap.account, &peer, &segments)
            .await
            .map_err(ActionError::Internal)?;

        let short_id = self
            .store
            .intern_message(&snap.account, peer.chat_type, &peer.uid, &native_id, "0")
            .await
            .map_err(ActionError::Internal)?;

        Ok(json!({ "message_id": short_id }))
    }

    async fn action_send_forward_msg(
        &self,
        p: &Value,
        mode: TargetMode,
    ) -> std::result::Result<Value, ActionError> {
        let peer = self.resolve_target_peer(p, mode).await?;
        let raw_nodes = p
            .get("messages")
            .or_else(|| p.get("message"))
            .ok_or_else(|| ActionError::BadRequest("缺少 messages 参数".into()))?;
        let segments = parse_message_input(raw_nodes, false)
            .map_err(|e| ActionError::BadRequest(e.to_string()))?;
        if segments.is_empty() {
            return Err(ActionError::BadRequest("合并转发节点不能为空".into()));
        }
        self.send_forward_nodes(&peer, &segments).await
    }

    async fn send_forward_nodes(
        &self,
        target_peer: &Peer,
        nodes: &[Ob11Segment],
    ) -> std::result::Result<Value, ActionError> {
        let snap = self.bridge.snapshot().await;
        if snap.self_uid.is_empty() {
            return Err(ActionError::Internal(anyhow!(
                "宿主未返回 self_uid，无法构建原生合并转发"
            )));
        }
        let self_peer = Peer {
            chat_type: 1,
            uid: snap.self_uid.clone(),
        };

        let mut source_ids = Vec::with_capacity(nodes.len());
        let mut names = Vec::with_capacity(nodes.len());

        for node in nodes {
            if node.kind != "node" {
                return Err(ActionError::BadRequest(
                    "合并转发列表中只能包含 type=node 的节点".into(),
                ));
            }
            let show_name = node
                .get_str("name")
                .or_else(|| node.get_str("nickname"))
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| snap.self_nick.clone());

            if let Some(ref_id_str) = node.get_str("id") {
                let short_id = ref_id_str.parse::<i32>().map_err(|_| {
                    ActionError::BadRequest(format!("无效的转发节点消息 ID：{ref_id_str}"))
                })?;
                let stored = self
                    .store
                    .by_short_id(&snap.account, short_id)
                    .await
                    .map_err(ActionError::Internal)?
                    .ok_or_else(|| {
                        ActionError::BadRequest(format!("未找到转发引用的消息：{short_id}"))
                    })?;
                if stored.chat_type == self_peer.chat_type && stored.peer_uid == self_peer.uid {
                    source_ids.push(stored.native_id);
                    names.push(show_name);
                    continue;
                }
            }

            let content_val = node
                .data
                .get("content")
                .or_else(|| node.data.get("message"))
                .ok_or_else(|| ActionError::BadRequest("自定义转发节点缺少 content 字段".into()))?;
            let inner_segments = parse_message_input(content_val, false)
                .map_err(|e| ActionError::BadRequest(e.to_string()))?;
            if inner_segments.is_empty() {
                continue;
            }
            let sent_native_id = self
                .send_segments_to_peer(&snap.account, &self_peer, &inner_segments)
                .await
                .map_err(ActionError::Internal)?;
            let _ = self
                .store
                .intern_message(
                    &snap.account,
                    self_peer.chat_type,
                    &self_peer.uid,
                    &sent_native_id,
                    "0",
                )
                .await;
            source_ids.push(sent_native_id);
            names.push(show_name);
        }

        if source_ids.is_empty() {
            return Err(ActionError::BadRequest("有效转发节点为空".into()));
        }

        let card_native_id = self
            .bridge
            .relay_merged_and_confirm(
                &self_peer,
                target_peer,
                source_ids,
                names,
                Duration::from_secs(20),
            )
            .await
            .map_err(ActionError::Internal)?;

        let card_short_id = self
            .store
            .intern_message(
                &snap.account,
                target_peer.chat_type,
                &target_peer.uid,
                &card_native_id,
                "0",
            )
            .await
            .map_err(ActionError::Internal)?;

        Ok(json!({
            "message_id": card_short_id,
            "forward_id": card_short_id.to_string(),
            "res_id": card_native_id,
        }))
    }

    async fn send_segments_to_peer(
        &self,
        account: &str,
        peer: &Peer,
        segments: &[Ob11Segment],
    ) -> Result<String> {
        let mut reply_to: Option<String> = None;
        let mut out_segments: Vec<OutgoingSegment> = Vec::new();
        let mut out_attachments: Vec<OutgoingAttachment> = Vec::new();
        let mut _temp_guards: Vec<PreparedFile> = Vec::new();

        for seg in segments {
            match seg.kind.as_str() {
                "reply" => {
                    if let Some(id_str) = seg.get_str("id")
                        && let Ok(short_id) = id_str.parse::<i32>()
                        && let Some(stored) = self.store.by_short_id(account, short_id).await?
                    {
                        reply_to = Some(stored.native_id);
                    }
                }
                "text" => {
                    if let Some(t) = seg.get_str("text")
                        && !t.is_empty()
                    {
                        out_segments.push(OutgoingSegment {
                            text: t,
                            all: None,
                            uid: None,
                            uin: None,
                        });
                    }
                }
                "at" => {
                    if peer.chat_type != 2 {
                        continue;
                    }
                    let qq = seg.get_str("qq").unwrap_or_default();
                    if qq == "all" {
                        out_segments.push(OutgoingSegment {
                            text: "@全体成员".into(),
                            all: Some(true),
                            uid: None,
                            uin: None,
                        });
                    } else if !qq.is_empty() {
                        let (uid, display) =
                            self.resolve_group_mention(account, &peer.uid, &qq).await?;
                        let label = seg
                            .get_str("name")
                            .filter(|s| !s.is_empty())
                            .unwrap_or(display);
                        out_segments.push(OutgoingSegment {
                            text: format!("@{label}"),
                            all: None,
                            uid: Some(uid),
                            uin: Some(qq),
                        });
                    }
                }
                "face" => {
                    if let Some(face_id) = seg.get_str("id") {
                        out_attachments.push(OutgoingAttachment {
                            kind: "face".into(),
                            path: None,
                            name: None,
                            width: None,
                            height: None,
                            element_id: Some(face_id),
                        });
                    }
                }
                "image" => {
                    let file_spec = seg
                        .get_str("file")
                        .or_else(|| seg.get_str("url"))
                        .context("image 消息段缺少 file 字段")?;
                    let name_hint = seg.get_str("name");
                    let prepared = self
                        .media
                        .prepare_outbound_file(&file_spec, name_hint.as_deref())
                        .await?;
                    let (w, h) = probe_image_dimensions(&prepared.path)?;
                    let sub_type = seg
                        .data
                        .get("sub_type")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0);
                    out_attachments.push(OutgoingAttachment {
                        kind: if sub_type == 1 { "sticker" } else { "image" }.into(),
                        path: Some(prepared.path.to_string_lossy().into_owned()),
                        name: prepared.display_name.clone(),
                        width: Some(w),
                        height: Some(h),
                        element_id: None,
                    });
                    _temp_guards.push(prepared);
                }
                "file" | "video" | "record" => {
                    let file_spec = seg
                        .get_str("file")
                        .or_else(|| seg.get_str("url"))
                        .with_context(|| format!("{} 消息段缺少 file 字段", seg.kind))?;
                    let name_hint = seg.get_str("name");
                    let prepared = self
                        .media
                        .prepare_outbound_file(&file_spec, name_hint.as_deref())
                        .await?;
                    out_attachments.push(OutgoingAttachment {
                        kind: "file".into(),
                        path: Some(prepared.path.to_string_lossy().into_owned()),
                        name: prepared.display_name.clone(),
                        width: None,
                        height: None,
                        element_id: None,
                    });
                    _temp_guards.push(prepared);
                }
                "json" => {
                    if let Some(raw_json) = seg.get_str("data") {
                        out_segments.push(OutgoingSegment {
                            text: raw_json,
                            all: None,
                            uid: None,
                            uin: None,
                        });
                    }
                }
                "markdown" => {
                    if let Some(md) = seg.get_str("content") {
                        out_segments.push(OutgoingSegment {
                            text: md,
                            all: None,
                            uid: None,
                            uin: None,
                        });
                    }
                }
                _ => {}
            }
        }

        if out_segments.is_empty() && out_attachments.is_empty() {
            bail!("转换后没有可发送的有效消息元素");
        }

        self.bridge
            .send_and_confirm(
                peer,
                reply_to,
                out_segments,
                out_attachments,
                Duration::from_secs(30),
            )
            .await
    }

    async fn resolve_group_mention(
        &self,
        account: &str,
        group_code: &str,
        target_uin: &str,
    ) -> Result<(String, String)> {
        if let Ok(Some(m)) = self
            .find_group_member(account, group_code, target_uin, false)
            .await
        {
            return Ok((m.uid, m.name));
        }

        let uid = self.resolve_uid_for_uin(account, target_uin).await?;
        Ok((uid, target_uin.to_owned()))
    }

    async fn action_delete_msg(&self, p: &Value) -> std::result::Result<Value, ActionError> {
        let short_id = param_i32(p, "message_id")
            .ok_or_else(|| ActionError::BadRequest("缺少有效的 message_id 参数".into()))?;
        let snap = self.bridge.snapshot().await;
        let stored = self
            .store
            .by_short_id(&snap.account, short_id)
            .await
            .map_err(ActionError::Internal)?
            .ok_or_else(|| ActionError::BadRequest(format!("找不到消息：{short_id}")))?;

        let _: Value = self
            .bridge
            .call_mutating(
                "messages.recall",
                json!({
                    "peer": { "chat_type": stored.chat_type, "uid": stored.peer_uid },
                    "id": stored.native_id,
                }),
            )
            .await
            .map_err(ActionError::Internal)?;

        Ok(json!({}))
    }

    async fn action_get_msg(&self, p: &Value) -> std::result::Result<Value, ActionError> {
        let short_id = param_i32(p, "message_id")
            .ok_or_else(|| ActionError::BadRequest("缺少有效的 message_id 参数".into()))?;
        let snap = self.bridge.snapshot().await;
        let stored = self
            .store
            .by_short_id(&snap.account, short_id)
            .await
            .map_err(ActionError::Internal)?
            .ok_or_else(|| ActionError::BadRequest(format!("找不到消息：{short_id}")))?;

        #[derive(Deserialize)]
        struct GetResp {
            messages: Vec<BridgeMessage>,
        }
        let peer = json!({ "chat_type": stored.chat_type, "uid": stored.peer_uid });
        let mut resp: GetResp = self
            .bridge
            .call(
                "messages.get",
                json!({
                    "peer": peer,
                    "ids": [stored.native_id],
                }),
            )
            .await
            .map_err(ActionError::Internal)?;

        if resp.messages.is_empty()
            && !stored.seq.is_empty()
            && stored.seq != "0"
            && let Ok(seq_resp) = self
                .bridge
                .call::<GetResp>(
                    "messages.sequence",
                    json!({
                        "peer": peer,
                        "seq": stored.seq,
                    }),
                )
                .await
            && !seq_resp.messages.is_empty()
        {
            resp = seq_resp;
        }

        let msg = resp
            .messages
            .first()
            .ok_or_else(|| ActionError::Internal(anyhow!("QQ 原生历史中未找到该消息")))?;

        self.bridge_msg_to_ob11(msg)
            .await
            .map_err(ActionError::Internal)
    }

    async fn action_get_forward_msg(&self, p: &Value) -> std::result::Result<Value, ActionError> {
        let raw_id = param_str(p, "id")
            .or_else(|| param_str(p, "message_id"))
            .ok_or_else(|| ActionError::BadRequest("缺少 id 或 message_id 参数".into()))?;
        let snap = self.bridge.snapshot().await;

        let stored = if let Ok(short_id) = raw_id.parse::<i32>() {
            self.store
                .by_short_id(&snap.account, short_id)
                .await
                .map_err(ActionError::Internal)?
        } else {
            self.store
                .by_native_id(&snap.account, &raw_id)
                .await
                .map_err(ActionError::Internal)?
        }
        .ok_or_else(|| ActionError::BadRequest(format!("找不到合并转发卡片：{raw_id}")))?;

        #[derive(Deserialize)]
        struct ForwardResp {
            messages: Vec<BridgeMessage>,
        }
        let resp: ForwardResp = self
            .bridge
            .call(
                "messages.forward",
                json!({
                    "peer": { "chat_type": stored.chat_type, "uid": stored.peer_uid },
                    "path": [stored.native_id],
                }),
            )
            .await
            .map_err(ActionError::Internal)?;

        let mut converted = Vec::with_capacity(resp.messages.len());
        for child in &resp.messages {
            if let Ok(item) = self.bridge_msg_to_ob11(child).await {
                converted.push(item);
            }
        }
        Ok(json!({ "messages": converted }))
    }

    async fn action_set_emoji_like(&self, p: &Value) -> std::result::Result<Value, ActionError> {
        let short_id = param_i32(p, "message_id")
            .ok_or_else(|| ActionError::BadRequest("缺少有效的 message_id 参数".into()))?;
        let emoji_id = param_str(p, "emoji_id")
            .ok_or_else(|| ActionError::BadRequest("缺少 emoji_id 参数".into()))?;
        let set = param_bool(p, "set").unwrap_or(true);
        let code = emoji_id
            .parse::<u32>()
            .map_err(|_| ActionError::BadRequest("无效的 emoji_id".into()))?;
        let emoji_type = if code > 1000 { "2" } else { "1" };

        let snap = self.bridge.snapshot().await;
        let stored = self
            .store
            .by_short_id(&snap.account, short_id)
            .await
            .map_err(ActionError::Internal)?
            .ok_or_else(|| ActionError::BadRequest(format!("找不到消息：{short_id}")))?;

        let _: Value = self
            .bridge
            .call_mutating(
                "reactions.set",
                json!({
                    "peer": { "chat_type": stored.chat_type, "uid": stored.peer_uid },
                    "id": stored.native_id,
                    "emoji_id": emoji_id,
                    "emoji_type": emoji_type,
                    "set": set,
                }),
            )
            .await
            .map_err(ActionError::Internal)?;

        Ok(json!({}))
    }

    async fn action_mark_read(
        &self,
        action: &str,
        p: &Value,
    ) -> std::result::Result<Value, ActionError> {
        let peer = if let Some(short_id) = param_i32(p, "message_id") {
            let snap = self.bridge.snapshot().await;
            let stored = self
                .store
                .by_short_id(&snap.account, short_id)
                .await
                .map_err(ActionError::Internal)?
                .ok_or_else(|| ActionError::BadRequest(format!("找不到消息：{short_id}")))?;
            Peer {
                chat_type: stored.chat_type,
                uid: stored.peer_uid,
            }
        } else {
            let mode = match action {
                "mark_group_msg_as_read" => TargetMode::Group,
                "mark_private_msg_as_read" => TargetMode::Private,
                _ => TargetMode::Auto,
            };
            self.resolve_target_peer(p, mode).await?
        };

        let _: Value = self
            .bridge
            .call_mutating("messages.read", json!({ "peer": peer }))
            .await
            .map_err(ActionError::Internal)?;
        Ok(json!({}))
    }

    async fn action_get_stranger_info(&self, p: &Value) -> std::result::Result<Value, ActionError> {
        let user_id = param_str(p, "user_id")
            .ok_or_else(|| ActionError::BadRequest("缺少 user_id 参数".into()))?;
        let snap = self.bridge.snapshot().await;
        let uid = self
            .resolve_uid_for_uin(&snap.account, &user_id)
            .await
            .map_err(ActionError::Internal)?;
        let info: ProfileInfo = self
            .bridge
            .call("profiles.info", json!({ "uid": uid }))
            .await
            .map_err(ActionError::Internal)?;

        Ok(json!({
            "user_id": user_id.parse::<i64>().unwrap_or(0),
            "uid": info.uid,
            "nickname": info.nick,
            "remark": info.remark,
            "long_nick": info.signature,
            "sex": "unknown",
            "age": 0,
        }))
    }

    async fn action_get_friend_list(&self) -> std::result::Result<Value, ActionError> {
        #[derive(Deserialize)]
        struct ContactsResp {
            items: Vec<ContactItem>,
        }
        let snap = self.bridge.snapshot().await;
        let resp: ContactsResp = self
            .bridge
            .call("contacts.list", json!({}))
            .await
            .map_err(ActionError::Internal)?;

        let mut friends = Vec::new();
        let mut pairs = Vec::new();
        for item in resp.items {
            if item.peer.chat_type != 1 {
                continue;
            }
            let uin = if !item.uin.is_empty() {
                item.uin
            } else {
                self.resolve_uin_for_uid(&snap.account, &item.peer.uid)
                    .await
                    .unwrap_or_default()
            };
            let Ok(user_id) = uin.parse::<i64>() else {
                continue;
            };
            pairs.push((uin, item.peer.uid.clone()));
            friends.push(json!({
                "user_id": user_id,
                "nickname": if !item.nick.is_empty() { item.nick } else { item.name },
                "remark": item.remark,
            }));
        }
        let _ = self.store.put_identities(&snap.account, pairs).await;
        Ok(Value::Array(friends))
    }

    async fn action_get_group_list(&self) -> std::result::Result<Value, ActionError> {
        #[derive(Deserialize)]
        struct ContactsResp {
            items: Vec<ContactItem>,
        }
        let resp: ContactsResp = self
            .bridge
            .call("contacts.list", json!({}))
            .await
            .map_err(ActionError::Internal)?;

        let mut groups = Vec::new();
        for item in resp.items {
            if item.peer.chat_type != 2 {
                continue;
            }
            let Ok(group_id) = item.peer.uid.parse::<i64>() else {
                continue;
            };
            groups.push(json!({
                "group_id": group_id,
                "group_name": item.name,
                "group_remark": item.remark,
                "member_count": item.member_count.parse::<i64>().unwrap_or(0),
                "max_member_count": item.max_member_count.parse::<i64>().unwrap_or(0),
            }));
        }
        Ok(Value::Array(groups))
    }

    async fn action_get_group_info(&self, p: &Value) -> std::result::Result<Value, ActionError> {
        let group_id = param_str(p, "group_id")
            .ok_or_else(|| ActionError::BadRequest("缺少 group_id 参数".into()))?;
        crate::config::validate_uin(&group_id)
            .map_err(|e| ActionError::BadRequest(e.to_string()))?;

        let info: GroupInfo = self
            .bridge
            .call(
                "groups.info",
                json!({ "peer": { "chat_type": 2, "uid": group_id } }),
            )
            .await
            .map_err(ActionError::Internal)?;

        Ok(json!({
            "group_id": group_id.parse::<i64>().unwrap_or(0),
            "group_name": info.name,
            "group_memo": info.description,
            "group_remark": info.remark,
            "member_count": info.members.parse::<i64>().unwrap_or(0),
            "max_member_count": info.capacity.parse::<i64>().unwrap_or(0),
        }))
    }

    async fn action_get_group_member_list(
        &self,
        p: &Value,
    ) -> std::result::Result<Value, ActionError> {
        let group_id = param_str(p, "group_id")
            .ok_or_else(|| ActionError::BadRequest("缺少 group_id 参数".into()))?;
        crate::config::validate_uin(&group_id)
            .map_err(|e| ActionError::BadRequest(e.to_string()))?;
        let no_cache = param_bool(p, "no_cache").unwrap_or(false);
        let gid_num = group_id.parse::<i64>().unwrap_or(0);

        let snap = self.bridge.snapshot().await;
        let cached = self
            .get_group_members_cached(&snap.account, &group_id, no_cache)
            .await
            .map_err(ActionError::Internal)?;

        let mut out = Vec::with_capacity(cached.ordered.len());
        for m in &cached.ordered {
            let Ok(uid_num) = m.uin.parse::<i64>() else {
                continue;
            };
            out.push(member_to_ob11_json(gid_num, uid_num, m));
        }
        Ok(Value::Array(out))
    }

    async fn action_get_group_member_info(
        &self,
        p: &Value,
    ) -> std::result::Result<Value, ActionError> {
        let group_id = param_str(p, "group_id")
            .ok_or_else(|| ActionError::BadRequest("缺少 group_id 参数".into()))?;
        let user_id = param_str(p, "user_id")
            .ok_or_else(|| ActionError::BadRequest("缺少 user_id 参数".into()))?;
        crate::config::validate_uin(&group_id)
            .map_err(|e| ActionError::BadRequest(e.to_string()))?;
        crate::config::validate_uin(&user_id)
            .map_err(|e| ActionError::BadRequest(e.to_string()))?;
        let no_cache = param_bool(p, "no_cache").unwrap_or(false);

        let snap = self.bridge.snapshot().await;
        let member = self
            .find_group_member(&snap.account, &group_id, &user_id, no_cache)
            .await
            .map_err(ActionError::Internal)?
            .ok_or_else(|| ActionError::BadRequest(format!("群内未找到成员：{user_id}")))?;

        Ok(member_to_ob11_json(
            group_id.parse::<i64>().unwrap_or(0),
            user_id.parse::<i64>().unwrap_or(0),
            &member,
        ))
    }

    async fn action_get_msg_history(
        &self,
        p: &Value,
        mode: TargetMode,
    ) -> std::result::Result<Value, ActionError> {
        let peer = self.resolve_target_peer(p, mode).await?;
        let count = param_i32(p, "count").unwrap_or(20).clamp(1, 100);
        let snap = self.bridge.snapshot().await;

        let mut before: Option<String> = None;
        if let Some(anchor_short) =
            param_i32(p, "message_seq").or_else(|| param_i32(p, "message_id"))
            && anchor_short > 0
            && let Some(stored) = self
                .store
                .by_short_id(&snap.account, anchor_short)
                .await
                .map_err(ActionError::Internal)?
        {
            before = Some(stored.native_id);
        }

        #[derive(Deserialize)]
        struct HistoryResp {
            messages: Vec<BridgeMessage>,
        }
        let resp: HistoryResp = self
            .bridge
            .call(
                "messages.history",
                json!({
                    "peer": peer,
                    "before": before,
                    "limit": count,
                }),
            )
            .await
            .map_err(ActionError::Internal)?;

        let mut messages = Vec::with_capacity(resp.messages.len());
        for m in &resp.messages {
            if m.system_notice || m.recalled {
                continue;
            }
            if let Ok(ob) = self.bridge_msg_to_ob11(m).await {
                messages.push(ob);
            }
        }
        Ok(json!({ "messages": messages }))
    }

    async fn action_get_media(&self, p: &Value) -> std::result::Result<Value, ActionError> {
        let file = param_str(p, "file")
            .or_else(|| param_str(p, "file_id"))
            .ok_or_else(|| ActionError::BadRequest("缺少 file 参数".into()))?;
        let prepared = self
            .media
            .prepare_outbound_file(&file, None)
            .await
            .map_err(ActionError::Internal)?;
        let encoded = self
            .media
            .encode_local_file_for_onebot(&prepared.path)
            .await
            .map_err(ActionError::Internal)?;
        let b64 = encoded.strip_prefix("base64://").unwrap_or("");
        Ok(json!({
            "file": prepared.path.to_string_lossy(),
            "url": crate::onebot::media::path_to_file_uri(&prepared.path),
            "base64": b64,
        }))
    }
}

fn member_to_ob11_json(group_id: i64, user_id: i64, m: &MemberItem) -> Value {
    let nickname = if !m.nick.is_empty() {
        m.nick.as_str()
    } else {
        m.name.as_str()
    };
    json!({
        "group_id": group_id,
        "user_id": user_id,
        "nickname": nickname,
        "card": m.card,
        "sex": "unknown",
        "age": 0,
        "area": "",
        "join_time": m.join_time.parse::<i64>().unwrap_or(0),
        "last_sent_time": m.last_sent_time.parse::<i64>().unwrap_or(0),
        "level": "0",
        "role": match m.role.as_str() {
            "owner" | "admin" => m.role.as_str(),
            _ => "member",
        },
        "unfriendly": false,
        "title": m.title,
        "title_expire_time": 0,
        "card_changeable": true,
        "shut_up_timestamp": m.shut_up_timestamp.parse::<i64>().unwrap_or(0),
    })
}

enum ActionError {
    BadRequest(String),
    Unsupported(String),
    Internal(anyhow::Error),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn member_role_normalizes_unknown_values_to_member() {
        for (raw, expected) in [
            ("owner", "owner"),
            ("admin", "admin"),
            ("member", "member"),
            ("unknown", "member"),
            ("", "member"),
        ] {
            let m = MemberItem {
                role: raw.to_string(),
                ..Default::default()
            };
            let v = member_to_ob11_json(100, 200, &m);
            assert_eq!(v["role"], expected);
        }
    }
}
