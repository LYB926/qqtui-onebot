use crate::{
    bridge::{BridgeEvent, BridgeMessage, MessagePart, Peer},
    config::PostFormat,
    onebot::{OneBotEngine, cqcode::encode_segments_to_cq, now_unix_secs, types::Ob11Segment},
};
use anyhow::Result;
use serde_json::{Map, Value, json};

impl OneBotEngine {
    pub async fn handle_bridge_event(&self, ev: BridgeEvent) -> Vec<Value> {
        let mut out = Vec::new();
        if ev.kind == "messages" {
            for m in ev.messages {
                match self.process_incoming_message(m).await {
                    Ok(Some(payload)) => out.push(payload),
                    Ok(None) => {}
                    Err(err) => tracing::warn!("转换桥接消息事件失败：{err}"),
                }
            }
        } else if ev.kind == "messages.invalidated"
            && let (Some(peer), Some(msg_seq)) = (ev.peer, ev.msg_seq)
            && let Ok(Some(stored)) = self
                .store
                .by_seq(&ev.account, peer.chat_type, &peer.uid, &msg_seq)
                .await
        {
            #[derive(serde::Deserialize)]
            struct Page {
                #[serde(default)]
                items: Vec<BridgeMessage>,
            }
            if let Ok(page) = self
                .bridge
                .call::<Page>(
                    "messages.around",
                    json!({
                        "account": ev.account,
                        "peer": peer,
                        "around": stored.native_id,
                        "limit": 5,
                    }),
                )
                .await
            {
                for m in page
                    .items
                    .into_iter()
                    .filter(|m| m.id == stored.native_id && m.recalled)
                {
                    if let Ok(Some(payload)) = self.process_incoming_message(m).await {
                        out.push(payload);
                    }
                }
            }
        }
        out
    }

    async fn process_incoming_message(&self, m: BridgeMessage) -> Result<Option<Value>> {
        if m.id.is_empty() || m.id == "0" {
            return Ok(None);
        }

        // 1. Recall notice event
        if m.recalled {
            let msg_time = m.time.parse::<i64>().unwrap_or(0);
            if msg_time > 0 && msg_time < self.boot_time - 300 {
                return Ok(None);
            }
            let dedup_key = format!("recall:{}:{}:{}", m.peer.chat_type, m.peer.uid, m.id);
            if !self.reported_recalls.lock().unwrap().insert(dedup_key) {
                return Ok(None);
            }
            let short_id = self
                .store
                .intern_message(&m.account, m.peer.chat_type, &m.peer.uid, &m.id, &m.seq)
                .await?;
            let self_id = m.account.parse::<i64>().unwrap_or(0);
            let user_uin = self.extract_sender_uin(&m).await;
            let user_id = user_uin.parse::<i64>().unwrap_or(0);

            if m.peer.chat_type == 2 {
                let group_id = m.peer.uid.parse::<i64>().unwrap_or(0);
                let operator_id = if !m.revoke_operator_uid.is_empty() {
                    self.resolve_uin_for_uid(&m.account, &m.revoke_operator_uid)
                        .await
                        .ok()
                        .and_then(|s| s.parse::<i64>().ok())
                        .unwrap_or(user_id)
                } else {
                    user_id
                };
                return Ok(Some(json!({
                    "time": now_unix_secs(),
                    "self_id": self_id,
                    "post_type": "notice",
                    "notice_type": "group_recall",
                    "group_id": group_id,
                    "user_id": user_id,
                    "operator_id": operator_id,
                    "message_id": short_id,
                })));
            } else if m.peer.chat_type == 1 || m.peer.chat_type == 100 {
                return Ok(Some(json!({
                    "time": now_unix_secs(),
                    "self_id": self_id,
                    "post_type": "notice",
                    "notice_type": "friend_recall",
                    "user_id": user_id,
                    "message_id": short_id,
                })));
            }
            return Ok(None);
        }

        // 2. Poke notice event (gray tip busiId=1061)
        if let Some(poke) = &m.poke {
            let msg_time = m.time.parse::<i64>().unwrap_or(0);
            if msg_time > 0 && msg_time < self.boot_time - 5 {
                return Ok(None);
            }
            let dedup_key = format!("poke:{}:{}:{}", m.peer.chat_type, m.peer.uid, m.id);
            if !self.reported_msgs.lock().unwrap().insert(dedup_key) {
                return Ok(None);
            }
            let self_id = m.account.parse::<i64>().unwrap_or(0);
            let actor_uin = if !poke.actor_uin.is_empty() {
                poke.actor_uin.clone()
            } else {
                self.resolve_uin_for_uid(&m.account, &poke.actor_uid)
                    .await
                    .unwrap_or_default()
            };
            let target_uin = if !poke.target_uin.is_empty() {
                poke.target_uin.clone()
            } else {
                self.resolve_uin_for_uid(&m.account, &poke.target_uid)
                    .await
                    .unwrap_or_default()
            };
            let user_id = actor_uin.parse::<i64>().unwrap_or(0);
            let target_id = target_uin.parse::<i64>().unwrap_or(0);
            if user_id == 0 || target_id == 0 {
                return Ok(None);
            }
            let mut obj = json!({
                "time": if msg_time > 0 { msg_time } else { now_unix_secs() },
                "self_id": self_id,
                "post_type": "notice",
                "notice_type": "notify",
                "sub_type": "poke",
                "user_id": user_id,
                "target_id": target_id,
            });
            if m.peer.chat_type == 2
                && let Ok(gid) = m.peer.uid.parse::<i64>()
            {
                obj["group_id"] = json!(gid);
            }
            return Ok(Some(obj));
        }

        // Ignore non-message gray tips and unsupported chat types
        if m.system_notice || m.reaction_notice.is_some() {
            return Ok(None);
        }
        if !matches!(m.peer.chat_type, 1 | 2 | 100) {
            return Ok(None);
        }

        let msg_time = m.time.parse::<i64>().unwrap_or(0);
        if msg_time > 0 && msg_time < self.boot_time - 5 {
            return Ok(None);
        }

        // Wait until self-sent messages are confirmed before interning/reporting
        if m.is_self && m.send_status != 0 && m.send_status != 2 {
            return Ok(None);
        }

        // Always intern so future replies/recalls can locate it
        let _ = self
            .store
            .intern_message(&m.account, m.peer.chat_type, &m.peer.uid, &m.id, &m.seq)
            .await?;

        if m.is_self && !self.config.report_self_message {
            return Ok(None);
        }

        let dedup_key = format!("msg:{}:{}:{}", m.peer.chat_type, m.peer.uid, m.id);
        if !self.reported_msgs.lock().unwrap().insert(dedup_key) {
            return Ok(None);
        }

        let payload = self.bridge_msg_to_ob11(&m).await?;
        Ok(Some(payload))
    }

    async fn extract_sender_uin(&self, m: &BridgeMessage) -> String {
        if !m.sender_uin.is_empty() {
            if !m.sender_uid.is_empty() {
                let _ = self
                    .store
                    .put_identities(
                        &m.account,
                        vec![(m.sender_uin.clone(), m.sender_uid.clone())],
                    )
                    .await;
            }
            return m.sender_uin.clone();
        }
        if m.is_self && !m.account.is_empty() {
            return m.account.clone();
        }
        if !m.sender_uid.is_empty()
            && let Ok(uin) = self.resolve_uin_for_uid(&m.account, &m.sender_uid).await
        {
            return uin;
        }
        "0".to_owned()
    }

    pub async fn bridge_msg_to_ob11(&self, m: &BridgeMessage) -> Result<Value> {
        let short_id = self
            .store
            .intern_message(&m.account, m.peer.chat_type, &m.peer.uid, &m.id, &m.seq)
            .await?;

        let sender_uin = self.extract_sender_uin(m).await;
        let user_id = sender_uin.parse::<i64>().unwrap_or(0);
        let self_id = m.account.parse::<i64>().unwrap_or(0);
        let time = m
            .time
            .parse::<i64>()
            .ok()
            .filter(|t| *t > 0)
            .unwrap_or_else(now_unix_secs);

        let segments = self.build_ob11_segments(m).await?;
        let raw_message = encode_segments_to_cq(&segments);

        let (message_value, format_str) = match self.config.message_post_format {
            PostFormat::Array => (serde_json::to_value(&segments)?, "array"),
            PostFormat::String => (Value::String(raw_message.clone()), "string"),
        };

        let nickname = if !m.sender_nick.is_empty() {
            m.sender_nick.clone()
        } else {
            m.sender.clone()
        };

        let post_type = if m.is_self { "message_sent" } else { "message" };

        if m.peer.chat_type == 2 {
            let group_id = m.peer.uid.parse::<i64>().unwrap_or(0);
            Ok(json!({
                "time": time,
                "self_id": self_id,
                "post_type": post_type,
                "message_type": "group",
                "sub_type": "normal",
                "message_id": short_id,
                "message_seq": short_id,
                "real_id": short_id,
                "real_seq": m.seq,
                "group_id": group_id,
                "user_id": user_id,
                "message": message_value,
                "message_format": format_str,
                "raw_message": raw_message,
                "font": 0,
                "sender": {
                    "user_id": user_id,
                    "nickname": nickname,
                    "card": m.sender_card,
                    "role": "member",
                }
            }))
        } else {
            let sub_type = if m.peer.chat_type == 100 {
                "group"
            } else {
                "friend"
            };
            let mut obj = json!({
                "time": time,
                "self_id": self_id,
                "post_type": post_type,
                "message_type": "private",
                "sub_type": sub_type,
                "message_id": short_id,
                "message_seq": short_id,
                "real_id": short_id,
                "real_seq": m.seq,
                "user_id": user_id,
                "message": message_value,
                "message_format": format_str,
                "raw_message": raw_message,
                "font": 0,
                "sender": {
                    "user_id": user_id,
                    "nickname": nickname,
                }
            });
            if !m.peer_uin.is_empty()
                && let Ok(target_id) = m.peer_uin.parse::<i64>()
            {
                obj["target_id"] = json!(target_id);
            }
            Ok(obj)
        }
    }

    async fn resolve_reply_short_id(&self, m: &BridgeMessage) -> Option<i32> {
        if let Some(reply_native) = m.reply_to.as_deref().filter(|s| !s.is_empty() && *s != "0") {
            if let Ok(Some(stored)) = self.store.by_native_id(&m.account, reply_native).await {
                return Some(stored.short_id);
            }
            if let Ok(id) = self
                .store
                .intern_message(
                    &m.account,
                    m.peer.chat_type,
                    &m.peer.uid,
                    reply_native,
                    m.reply_seq.as_deref().unwrap_or("0"),
                )
                .await
            {
                return Some(id);
            }
        }
        if let Some(seq) = m
            .reply_seq
            .as_deref()
            .filter(|s| !s.is_empty() && *s != "0")
        {
            if let Ok(Some(stored)) = self
                .store
                .by_seq(&m.account, m.peer.chat_type, &m.peer.uid, seq)
                .await
            {
                return Some(stored.short_id);
            }
            #[derive(serde::Deserialize)]
            struct SeqResp {
                messages: Vec<BridgeMessage>,
            }
            if let Ok(resp) = self
                .bridge
                .call::<SeqResp>(
                    "messages.sequence",
                    json!({ "account": m.account, "peer": m.peer, "seq": seq }),
                )
                .await
                && let Some(orig) = resp.messages.first()
                && let Ok(id) = self
                    .store
                    .intern_message(
                        &m.account,
                        m.peer.chat_type,
                        &m.peer.uid,
                        &orig.id,
                        &orig.seq,
                    )
                    .await
            {
                return Some(id);
            }
        }
        None
    }

    async fn build_ob11_segments(&self, m: &BridgeMessage) -> Result<Vec<Ob11Segment>> {
        let mut segments = Vec::new();

        if let Some(reply_id) = self.resolve_reply_short_id(m).await {
            segments.push(Ob11Segment::reply(reply_id));
        }

        if m.forward.is_some() {
            let card_short_id = self
                .store
                .intern_message(&m.account, m.peer.chat_type, &m.peer.uid, &m.id, &m.seq)
                .await?;
            let mut data = Map::new();
            data.insert("id".into(), Value::String(card_short_id.to_string()));
            segments.push(Ob11Segment {
                kind: "forward".into(),
                data,
            });
            return Ok(segments);
        }

        if m.parts.is_empty() && !m.text.is_empty() {
            segments.push(Ob11Segment::text(m.text.clone()));
            return Ok(segments);
        }

        for (idx, part) in m.parts.iter().enumerate() {
            if let Some(mt) = m.mentions.iter().find(|mt| mt.part == idx) {
                if mt.all {
                    segments.push(Ob11Segment::at("all"));
                    continue;
                }
                let qq = if !mt.uin.is_empty() {
                    mt.uin.clone()
                } else if !mt.uid.is_empty() {
                    self.resolve_uin_for_uid(&m.account, &mt.uid)
                        .await
                        .unwrap_or_default()
                } else {
                    String::new()
                };
                if !qq.is_empty() {
                    segments.push(Ob11Segment::at(qq));
                    continue;
                }
            }

            if let Some(face) = m.faces.iter().find(|f| f.part == idx) {
                segments.push(Ob11Segment::face(&face.id));
                continue;
            }

            match part {
                MessagePart::Text { text } => {
                    if !text.is_empty() {
                        segments.push(Ob11Segment::text(text.clone()));
                    }
                }
                MessagePart::Attachment { element_id } => {
                    let Some(att) = m.attachments.iter().find(|a| &a.element_id == element_id)
                    else {
                        continue;
                    };
                    if att.kind == "emoji" {
                        segments.push(Ob11Segment::text(format!("[{}]", att.name)));
                        continue;
                    }
                    let peer = Peer {
                        chat_type: m.peer.chat_type,
                        uid: m.peer.uid.clone(),
                    };
                    match self
                        .media
                        .resolve_inbound_attachment(
                            &self.bridge,
                            &peer,
                            &m.id,
                            &att.element_id,
                            &att.path,
                            &m.forward_path,
                        )
                        .await
                    {
                        Ok((encoded_file, local_path)) => {
                            let mut data = Map::new();
                            let has_public_url = att.url.starts_with("https://gxh.vip.qq.com/")
                                || (!encoded_file.starts_with("base64://")
                                    && !att.url.is_empty()
                                    && (!att.url.contains("multimedia.nt.qq.com.cn")
                                        || att.url.contains("rkey=")));
                            data.insert("file".into(), Value::String(encoded_file));
                            if has_public_url {
                                data.insert("url".into(), Value::String(att.url.clone()));
                            }
                            data.insert(
                                "path".into(),
                                Value::String(local_path.to_string_lossy().into_owned()),
                            );
                            if !att.name.is_empty() {
                                data.insert("name".into(), Value::String(att.name.clone()));
                            }
                            if !att.size.is_empty() && att.size != "0" {
                                data.insert("file_size".into(), Value::String(att.size.clone()));
                            }
                            let seg_type = match att.kind.as_str() {
                                "image" => {
                                    data.insert("sub_type".into(), json!(0));
                                    "image"
                                }
                                "sticker" => {
                                    data.insert("sub_type".into(), json!(1));
                                    "image"
                                }
                                "audio" => "record",
                                "video" => "video",
                                _ => "file",
                            };
                            segments.push(Ob11Segment {
                                kind: seg_type.into(),
                                data,
                            });
                        }
                        Err(err) => {
                            tracing::warn!(
                                msg_id = %m.id,
                                element_id = %att.element_id,
                                "下载入站媒体失败，降级为文本占位：{err}"
                            );
                            segments.push(Ob11Segment::text(format!("[{}]", att.name)));
                        }
                    }
                }
            }
        }

        Ok(segments)
    }
}
