use anyhow::{Context, Result, anyhow};
use rusqlite::{Connection, OptionalExtension, params};
use sha2::{Digest, Sha256};
use std::{
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::{mpsc, oneshot};

const MAX_STORED_MESSAGES: i64 = 100_000;
const TRIM_THRESHOLD_MESSAGES: i64 = 110_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredMessage {
    pub short_id: i32,
    pub account: String,
    pub chat_type: u32,
    pub peer_uid: String,
    pub native_id: String,
    pub seq: String,
}

enum Command {
    InternMessage {
        account: String,
        chat_type: u32,
        peer_uid: String,
        native_id: String,
        seq: String,
        reply: oneshot::Sender<Result<i32>>,
    },
    ByShortId {
        account: String,
        short_id: i32,
        reply: oneshot::Sender<Result<Option<StoredMessage>>>,
    },
    ByNativeId {
        account: String,
        native_id: String,
        reply: oneshot::Sender<Result<Option<StoredMessage>>>,
    },
    BySeq {
        account: String,
        chat_type: u32,
        peer_uid: String,
        seq: String,
        reply: oneshot::Sender<Result<Option<StoredMessage>>>,
    },
    PutIdentities {
        account: String,
        pairs: Vec<(String, String)>,
        reply: oneshot::Sender<Result<()>>,
    },
    GetUid {
        account: String,
        uin: String,
        reply: oneshot::Sender<Result<Option<String>>>,
    },
    GetUin {
        account: String,
        uid: String,
        reply: oneshot::Sender<Result<Option<String>>>,
    },
}

#[derive(Clone)]
pub struct Store {
    tx: mpsc::Sender<Command>,
}

fn now_epoch_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn candidate_short_id(account: &str, chat_type: u32, peer_uid: &str, native_id: &str) -> i32 {
    let mut hasher = Sha256::new();
    hasher.update(format!("{account}|{chat_type}|{peer_uid}|{native_id}").as_bytes());
    let digest = hasher.finalize();
    let raw = u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]) & 0x7fff_ffff;
    raw.max(1) as i32
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
            crate::config::set_private_dir_mode(parent)?;
        }
        let path_buf = path.to_path_buf();
        let (init_tx, init_rx) = std::sync::mpsc::sync_channel::<Result<()>>(1);
        let (tx, mut rx) = mpsc::channel::<Command>(512);

        std::thread::Builder::new()
            .name("qqtui-onebot-sqlite".into())
            .spawn(move || {
                let conn = match init_db(&path_buf) {
                    Ok(c) => {
                        let _ = init_tx.send(Ok(()));
                        c
                    }
                    Err(e) => {
                        let _ = init_tx.send(Err(e));
                        return;
                    }
                };
                while let Some(cmd) = rx.blocking_recv() {
                    match cmd {
                        Command::InternMessage {
                            account,
                            chat_type,
                            peer_uid,
                            native_id,
                            seq,
                            reply,
                        } => {
                            let _ = reply.send(handle_intern_message(
                                &conn, &account, chat_type, &peer_uid, &native_id, &seq,
                            ));
                        }
                        Command::ByShortId {
                            account,
                            short_id,
                            reply,
                        } => {
                            let _ = reply.send(handle_by_short_id(&conn, &account, short_id));
                        }
                        Command::ByNativeId {
                            account,
                            native_id,
                            reply,
                        } => {
                            let _ = reply.send(handle_by_native_id(&conn, &account, &native_id));
                        }
                        Command::BySeq {
                            account,
                            chat_type,
                            peer_uid,
                            seq,
                            reply,
                        } => {
                            let _ = reply
                                .send(handle_by_seq(&conn, &account, chat_type, &peer_uid, &seq));
                        }
                        Command::PutIdentities {
                            account,
                            pairs,
                            reply,
                        } => {
                            let _ = reply.send(handle_put_identities(&conn, &account, &pairs));
                        }
                        Command::GetUid {
                            account,
                            uin,
                            reply,
                        } => {
                            let _ = reply.send(handle_get_uid(&conn, &account, &uin));
                        }
                        Command::GetUin {
                            account,
                            uid,
                            reply,
                        } => {
                            let _ = reply.send(handle_get_uin(&conn, &account, &uid));
                        }
                    }
                }
            })
            .context("启动 SQLite 工作线程失败")?;

        init_rx.recv().context("SQLite 工作线程意外退出")??;

        #[cfg(unix)]
        if path.exists() {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        }

        Ok(Self { tx })
    }

    pub async fn intern_message(
        &self,
        account: &str,
        chat_type: u32,
        peer_uid: &str,
        native_id: &str,
        seq: &str,
    ) -> Result<i32> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::InternMessage {
                account: account.to_owned(),
                chat_type,
                peer_uid: peer_uid.to_owned(),
                native_id: native_id.to_owned(),
                seq: seq.to_owned(),
                reply,
            })
            .await
            .map_err(|_| anyhow!("SQLite 存储通道已关闭"))?;
        rx.await.context("SQLite 响应已取消")?
    }

    pub async fn by_short_id(&self, account: &str, short_id: i32) -> Result<Option<StoredMessage>> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::ByShortId {
                account: account.to_owned(),
                short_id,
                reply,
            })
            .await
            .map_err(|_| anyhow!("SQLite 存储通道已关闭"))?;
        rx.await.context("SQLite 响应已取消")?
    }

    pub async fn by_native_id(
        &self,
        account: &str,
        native_id: &str,
    ) -> Result<Option<StoredMessage>> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::ByNativeId {
                account: account.to_owned(),
                native_id: native_id.to_owned(),
                reply,
            })
            .await
            .map_err(|_| anyhow!("SQLite 存储通道已关闭"))?;
        rx.await.context("SQLite 响应已取消")?
    }

    pub async fn by_seq(
        &self,
        account: &str,
        chat_type: u32,
        peer_uid: &str,
        seq: &str,
    ) -> Result<Option<StoredMessage>> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::BySeq {
                account: account.to_owned(),
                chat_type,
                peer_uid: peer_uid.to_owned(),
                seq: seq.to_owned(),
                reply,
            })
            .await
            .map_err(|_| anyhow!("SQLite 存储通道已关闭"))?;
        rx.await.context("SQLite 响应已取消")?
    }

    pub async fn put_identities(&self, account: &str, pairs: Vec<(String, String)>) -> Result<()> {
        if pairs.is_empty() {
            return Ok(());
        }
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::PutIdentities {
                account: account.to_owned(),
                pairs,
                reply,
            })
            .await
            .map_err(|_| anyhow!("SQLite 存储通道已关闭"))?;
        rx.await.context("SQLite 响应已取消")?
    }

    pub async fn get_uid(&self, account: &str, uin: &str) -> Result<Option<String>> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::GetUid {
                account: account.to_owned(),
                uin: uin.to_owned(),
                reply,
            })
            .await
            .map_err(|_| anyhow!("SQLite 存储通道已关闭"))?;
        rx.await.context("SQLite 响应已取消")?
    }

    pub async fn get_uin(&self, account: &str, uid: &str) -> Result<Option<String>> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::GetUin {
                account: account.to_owned(),
                uid: uid.to_owned(),
                reply,
            })
            .await
            .map_err(|_| anyhow!("SQLite 存储通道已关闭"))?;
        rx.await.context("SQLite 响应已取消")?
    }
}

fn init_db(path: &Path) -> Result<Connection> {
    let conn =
        Connection::open(path).with_context(|| format!("打开数据库失败：{}", path.display()))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS messages (
            short_id INTEGER PRIMARY KEY,
            account TEXT NOT NULL,
            chat_type INTEGER NOT NULL,
            peer_uid TEXT NOT NULL,
            native_id TEXT NOT NULL,
            seq TEXT NOT NULL DEFAULT '0',
            created_at INTEGER NOT NULL,
            UNIQUE(account, chat_type, peer_uid, native_id)
        );
        CREATE INDEX IF NOT EXISTS idx_messages_native ON messages(account, native_id);
        CREATE INDEX IF NOT EXISTS idx_messages_seq ON messages(account, chat_type, peer_uid, seq);

        CREATE TABLE IF NOT EXISTS identities (
            account TEXT NOT NULL,
            uin TEXT NOT NULL,
            uid TEXT NOT NULL,
            updated_at INTEGER NOT NULL,
            PRIMARY KEY(account, uin),
            UNIQUE(account, uid)
        );",
    )?;
    Ok(conn)
}

fn handle_intern_message(
    conn: &Connection,
    account: &str,
    chat_type: u32,
    peer_uid: &str,
    native_id: &str,
    seq: &str,
) -> Result<i32> {
    if let Some((existing_id, existing_seq)) = conn
        .query_row(
            "SELECT short_id, seq FROM messages WHERE account=?1 AND chat_type=?2 AND peer_uid=?3 AND native_id=?4",
            params![account, chat_type, peer_uid, native_id],
            |row| Ok((row.get::<_, i32>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?
    {
        if seq != "0" && !seq.is_empty() && existing_seq != seq {
            conn.execute(
                "UPDATE messages SET seq=?1 WHERE short_id=?2",
                params![seq, existing_id],
            )?;
        }
        return Ok(existing_id);
    }

    let now = now_epoch_secs();
    let base = candidate_short_id(account, chat_type, peer_uid, native_id) as u32;
    for step in 0..1024u32 {
        let candidate = (((base.wrapping_add(step)) & 0x7fff_ffff).max(1)) as i32;
        let inserted = conn.execute(
            "INSERT OR IGNORE INTO messages (short_id, account, chat_type, peer_uid, native_id, seq, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![candidate, account, chat_type, peer_uid, native_id, seq, now],
        )?;
        if inserted == 1 {
            let count: i64 = conn.query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0))?;
            if count > TRIM_THRESHOLD_MESSAGES {
                let remove = count - MAX_STORED_MESSAGES;
                conn.execute(
                    "DELETE FROM messages WHERE short_id IN (
                        SELECT short_id FROM messages ORDER BY created_at ASC LIMIT ?1
                    )",
                    params![remove],
                )?;
            }
            return Ok(candidate);
        }
        // Check if another concurrent path inserted the same native tuple
        if let Some(existing_id) = conn
            .query_row(
                "SELECT short_id FROM messages WHERE account=?1 AND chat_type=?2 AND peer_uid=?3 AND native_id=?4",
                params![account, chat_type, peer_uid, native_id],
                |row| row.get::<_, i32>(0),
            )
            .optional()?
        {
            return Ok(existing_id);
        }
    }
    Err(anyhow!("分配 OneBot 短消息 ID 失败：哈希探测超出上限"))
}

fn map_stored_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredMessage> {
    Ok(StoredMessage {
        short_id: row.get(0)?,
        account: row.get(1)?,
        chat_type: row.get(2)?,
        peer_uid: row.get(3)?,
        native_id: row.get(4)?,
        seq: row.get(5)?,
    })
}

fn handle_by_short_id(
    conn: &Connection,
    account: &str,
    short_id: i32,
) -> Result<Option<StoredMessage>> {
    Ok(conn
        .query_row(
            "SELECT short_id, account, chat_type, peer_uid, native_id, seq
             FROM messages WHERE short_id=?1 AND account=?2",
            params![short_id, account],
            map_stored_row,
        )
        .optional()?)
}

fn handle_by_native_id(
    conn: &Connection,
    account: &str,
    native_id: &str,
) -> Result<Option<StoredMessage>> {
    Ok(conn
        .query_row(
            "SELECT short_id, account, chat_type, peer_uid, native_id, seq
             FROM messages WHERE account=?1 AND native_id=?2 ORDER BY created_at DESC LIMIT 1",
            params![account, native_id],
            map_stored_row,
        )
        .optional()?)
}

fn handle_by_seq(
    conn: &Connection,
    account: &str,
    chat_type: u32,
    peer_uid: &str,
    seq: &str,
) -> Result<Option<StoredMessage>> {
    if seq.is_empty() || seq == "0" {
        return Ok(None);
    }
    Ok(conn
        .query_row(
            "SELECT short_id, account, chat_type, peer_uid, native_id, seq
             FROM messages WHERE account=?1 AND chat_type=?2 AND peer_uid=?3 AND seq=?4
             ORDER BY created_at DESC LIMIT 1",
            params![account, chat_type, peer_uid, seq],
            map_stored_row,
        )
        .optional()?)
}

fn handle_put_identities(
    conn: &Connection,
    account: &str,
    pairs: &[(String, String)],
) -> Result<()> {
    let now = now_epoch_secs();
    let tx = conn.unchecked_transaction()?;
    for (uin, uid) in pairs {
        if uin.is_empty() || uin == "0" || uid.is_empty() || uid.contains('*') {
            continue;
        }
        tx.execute(
            "DELETE FROM identities WHERE account=?1 AND (uin=?2 OR uid=?3)",
            params![account, uin, uid],
        )?;
        tx.execute(
            "INSERT INTO identities (account, uin, uid, updated_at) VALUES (?1, ?2, ?3, ?4)",
            params![account, uin, uid, now],
        )?;
    }
    tx.commit()?;
    Ok(())
}

fn handle_get_uid(conn: &Connection, account: &str, uin: &str) -> Result<Option<String>> {
    Ok(conn
        .query_row(
            "SELECT uid FROM identities WHERE account=?1 AND uin=?2",
            params![account, uin],
            |row| row.get(0),
        )
        .optional()?)
}

fn handle_get_uin(conn: &Connection, account: &str, uid: &str) -> Result<Option<String>> {
    Ok(conn
        .query_row(
            "SELECT uin FROM identities WHERE account=?1 AND uid=?2",
            params![account, uid],
            |row| row.get(0),
        )
        .optional()?)
}
