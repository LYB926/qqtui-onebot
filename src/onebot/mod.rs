pub mod actions;
pub mod cqcode;
pub mod events;
pub mod media;
pub mod types;

use crate::{
    bridge::{BridgeClient, MemberItem, ResolvedProfiles},
    config::{AppPaths, Config},
    onebot::media::MediaManager,
    store::Store,
};
use anyhow::{Result, bail};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::RwLock;

const MEMBER_CACHE_TTL: Duration = Duration::from_secs(15 * 60);
const MEMBER_CACHE_MISS_COOLDOWN: Duration = Duration::from_secs(5);
const MEMBER_CACHE_MAX_GROUPS: usize = 128;

pub struct CachedGroupMembers {
    pub fetched_at: Instant,
    pub by_uin: HashMap<String, MemberItem>,
    pub ordered: Vec<MemberItem>,
}

pub struct DedupRing {
    set: std::collections::HashSet<String>,
    order: VecDeque<String>,
    capacity: usize,
}

impl DedupRing {
    pub fn new(capacity: usize) -> Self {
        Self {
            set: std::collections::HashSet::with_capacity(capacity),
            order: VecDeque::with_capacity(capacity),
            capacity,
        }
    }

    pub fn insert(&mut self, key: String) -> bool {
        if self.set.contains(&key) {
            return false;
        }
        if self.order.len() >= self.capacity
            && let Some(oldest) = self.order.pop_front()
        {
            self.set.remove(&oldest);
        }
        self.set.insert(key.clone());
        self.order.push_back(key);
        true
    }
}

#[derive(Clone)]
pub struct OneBotEngine {
    pub config: Arc<Config>,
    pub paths: Arc<AppPaths>,
    pub store: Store,
    pub bridge: BridgeClient,
    pub media: MediaManager,
    pub boot_time: i64,
    pub reported_msgs: Arc<Mutex<DedupRing>>,
    pub reported_recalls: Arc<Mutex<DedupRing>>,
    member_cache: Arc<RwLock<HashMap<String, Arc<CachedGroupMembers>>>>,
}

pub fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

impl OneBotEngine {
    pub fn new(
        config: Config,
        paths: AppPaths,
        store: Store,
        bridge: BridgeClient,
    ) -> Result<Self> {
        let media = MediaManager::new(config.media.clone(), paths.cache_dir.join("outbound-temp"))?;
        Ok(Self {
            config: Arc::new(config),
            paths: Arc::new(paths),
            store,
            bridge,
            media,
            boot_time: now_unix_secs(),
            reported_msgs: Arc::new(Mutex::new(DedupRing::new(4096))),
            reported_recalls: Arc::new(Mutex::new(DedupRing::new(2048))),
            member_cache: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    pub async fn get_group_members_cached(
        &self,
        account: &str,
        group_id: &str,
        force_refresh: bool,
    ) -> Result<Arc<CachedGroupMembers>> {
        let cache_key = format!("{account}:{group_id}");
        if !force_refresh
            && let Some(existing) = self.member_cache.read().await.get(&cache_key).cloned()
            && existing.fetched_at.elapsed() < MEMBER_CACHE_TTL
        {
            return Ok(existing);
        }

        #[derive(Deserialize)]
        struct MembersResp {
            items: Vec<MemberItem>,
        }
        let resp: MembersResp = self
            .bridge
            .call(
                "members.list",
                json!({
                    "account": account,
                    "peer": { "chat_type": 2, "uid": group_id },
                }),
            )
            .await?;

        let mut pairs = Vec::with_capacity(resp.items.len());
        let mut by_uin = HashMap::with_capacity(resp.items.len());
        for m in &resp.items {
            if !m.uin.is_empty() && !m.uid.is_empty() {
                pairs.push((m.uin.clone(), m.uid.clone()));
                by_uin.insert(m.uin.clone(), m.clone());
            }
        }
        let _ = self.store.put_identities(account, pairs).await;

        let entry = Arc::new(CachedGroupMembers {
            fetched_at: Instant::now(),
            by_uin,
            ordered: resp.items,
        });

        let mut guard = self.member_cache.write().await;
        if !guard.contains_key(&cache_key)
            && guard.len() >= MEMBER_CACHE_MAX_GROUPS
            && let Some(oldest_key) = guard
                .iter()
                .min_by_key(|(_, v)| v.fetched_at)
                .map(|(k, _)| k.clone())
        {
            guard.remove(&oldest_key);
        }
        guard.insert(cache_key, entry.clone());
        Ok(entry)
    }

    pub async fn find_group_member(
        &self,
        account: &str,
        group_id: &str,
        user_id: &str,
        no_cache: bool,
    ) -> Result<Option<MemberItem>> {
        let snapshot = self
            .get_group_members_cached(account, group_id, no_cache)
            .await?;
        if let Some(m) = snapshot.by_uin.get(user_id) {
            return Ok(Some(m.clone()));
        }
        if !no_cache && snapshot.fetched_at.elapsed() >= MEMBER_CACHE_MISS_COOLDOWN {
            let refreshed = self
                .get_group_members_cached(account, group_id, true)
                .await?;
            return Ok(refreshed.by_uin.get(user_id).cloned());
        }
        Ok(None)
    }

    pub async fn resolve_uid_for_uin(&self, account: &str, uin: &str) -> Result<String> {
        crate::config::validate_uin(uin)?;
        if let Some(uid) = self.store.get_uid(account, uin).await? {
            return Ok(uid);
        }
        let resolved: ResolvedProfiles = self
            .bridge
            .call(
                "profiles.resolve",
                json!({
                    "account": account,
                    "uins": [uin],
                }),
            )
            .await?;
        if let Some(uid) = resolved.uin_to_uid.get(uin) {
            self.store
                .put_identities(account, vec![(uin.to_owned(), uid.clone())])
                .await?;
            return Ok(uid.clone());
        }
        bail!("无法将 QQ 号 {uin} 解析为原生 UID")
    }

    pub async fn resolve_uin_for_uid(&self, account: &str, uid: &str) -> Result<String> {
        if uid.is_empty() {
            bail!("空的原生 UID");
        }
        if let Some(uin) = self.store.get_uin(account, uid).await? {
            return Ok(uin);
        }
        let resolved: ResolvedProfiles = self
            .bridge
            .call(
                "profiles.resolve",
                json!({
                    "account": account,
                    "uids": [uid],
                }),
            )
            .await?;
        if let Some(uin) = resolved.uid_to_uin.get(uid) {
            self.store
                .put_identities(account, vec![(uin.clone(), uid.to_owned())])
                .await?;
            return Ok(uin.clone());
        }
        bail!("无法将原生 UID {uid} 解析为 QQ 号")
    }
}
