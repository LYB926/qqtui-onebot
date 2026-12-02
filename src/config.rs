use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    path::{Path, PathBuf},
};

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PostFormat {
    #[default]
    Array,
    String,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum InboundMediaMode {
    #[default]
    Base64,
    File,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct MediaConfig {
    pub inbound_mode: InboundMediaMode,
    pub max_inline_bytes: usize,
    pub download_timeout_secs: u64,
}

impl Default for MediaConfig {
    fn default() -> Self {
        Self {
            inbound_mode: InboundMediaMode::Base64,
            max_inline_bytes: 8 * 1024 * 1024,
            download_timeout_secs: 60,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct ReverseWsConfig {
    pub enable: bool,
    pub url: String,
    pub token: String,
    pub reconnect_interval_ms: u64,
    pub heartbeat_interval_ms: u64,
}

impl Default for ReverseWsConfig {
    fn default() -> Self {
        Self {
            enable: true,
            url: "ws://127.0.0.1:6199/ws".to_owned(),
            token: String::new(),
            reconnect_interval_ms: 5000,
            heartbeat_interval_ms: 20000,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct ServerConfig {
    pub enable: bool,
    pub host: String,
    pub port: u16,
    pub token: String,
    pub heartbeat_interval_ms: u64,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            enable: false,
            host: "127.0.0.1".to_owned(),
            port: 3000,
            token: String::new(),
            heartbeat_interval_ms: 30000,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct Config {
    pub account: String,
    pub bridge_socket: Option<PathBuf>,
    pub message_post_format: PostFormat,
    pub report_self_message: bool,
    pub media: MediaConfig,
    pub reverse_ws: Vec<ReverseWsConfig>,
    pub server: ServerConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            account: String::new(),
            bridge_socket: None,
            message_post_format: PostFormat::Array,
            report_self_message: false,
            media: MediaConfig::default(),
            reverse_ws: vec![ReverseWsConfig::default()],
            server: ServerConfig::default(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct AppPaths {
    pub config_file: PathBuf,
    pub state_dir: PathBuf,
    pub cache_dir: PathBuf,
    pub qqtui_state_dir: PathBuf,
    pub qqtui_runtime_dir: PathBuf,
}

pub fn validate_uin(uin: &str) -> Result<()> {
    anyhow::ensure!(
        !uin.is_empty()
            && uin.len() <= 20
            && !uin.starts_with('0')
            && uin.bytes().all(|b| b.is_ascii_digit())
            && uin.parse::<u64>().is_ok(),
        "无效的十进制 QQ 号：{uin}"
    );
    Ok(())
}

impl AppPaths {
    pub fn discover(account: Option<&str>, explicit_config: Option<&Path>) -> Result<Self> {
        let base = directories::BaseDirs::new().context("无法确定当前用户的 XDG 目录")?;
        let state_root = base.state_dir().unwrap_or(base.data_local_dir());
        let qqtui_state_dir = state_root.join("qqtui");
        let qqtui_runtime_dir = base
            .runtime_dir()
            .map(|p| p.join("qqtui"))
            .unwrap_or_else(|| qqtui_state_dir.join("runtime"));

        let mut config_dir = base.config_dir().join("qqtui-onebot");
        let mut state_dir = state_root.join("qqtui-onebot");
        let mut cache_dir = base.cache_dir().join("qqtui-onebot");

        if let Some(acc) = account.filter(|a| !a.is_empty() && *a != "default") {
            validate_uin(acc)?;
            config_dir = config_dir.join("accounts").join(acc);
            state_dir = state_dir.join("accounts").join(acc);
            cache_dir = cache_dir.join("accounts").join(acc);
        }

        let config_file = explicit_config
            .map(Path::to_path_buf)
            .unwrap_or_else(|| config_dir.join("config.toml"));

        Ok(Self {
            config_file,
            state_dir,
            cache_dir,
            qqtui_state_dir,
            qqtui_runtime_dir,
        })
    }

    pub fn ensure_dirs(&self) -> Result<()> {
        for dir in [&self.state_dir, &self.cache_dir] {
            fs::create_dir_all(dir)?;
            set_private_dir_mode(dir)?;
        }
        if let Some(parent) = self.config_file.parent() {
            fs::create_dir_all(parent)?;
            set_private_dir_mode(parent)?;
        }
        Ok(())
    }

    pub fn resolve_bridge_socket(
        &self,
        config: &Config,
        cli_account: Option<&str>,
    ) -> Result<PathBuf> {
        if let Some(explicit) = &config.bridge_socket {
            return Ok(explicit.clone());
        }
        let target_account = cli_account
            .filter(|a| !a.is_empty() && *a != "default")
            .or_else(|| {
                (!config.account.is_empty() && config.account != "default")
                    .then_some(config.account.as_str())
            });

        let Some(account) = target_account else {
            return Ok(self.qqtui_runtime_dir.join("bridge.sock"));
        };
        validate_uin(account)?;

        // Match qqtui's slot resolution: if the default slot owns this account, use it.
        let active_file = self.qqtui_state_dir.join("active-account.json");
        if let Ok(bytes) = fs::read(&active_file)
            && let Ok(val) = serde_json::from_slice::<serde_json::Value>(&bytes)
            && val["account"].as_str() == Some(account)
        {
            let account_sock = self
                .qqtui_runtime_dir
                .join("accounts")
                .join(account)
                .join("bridge.sock");
            if !account_sock.exists() {
                return Ok(self.qqtui_runtime_dir.join("bridge.sock"));
            }
        }

        Ok(self
            .qqtui_runtime_dir
            .join("accounts")
            .join(account)
            .join("bridge.sock"))
    }
}

impl Config {
    pub fn load_or_default(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let content = fs::read_to_string(path)
            .with_context(|| format!("读取配置文件失败：{}", path.display()))?;
        let cfg: Self = toml::from_str(&content)
            .with_context(|| format!("解析配置文件失败：{}", path.display()))?;
        if !cfg.account.is_empty() && cfg.account != "default" {
            validate_uin(&cfg.account)?;
        }
        Ok(cfg)
    }

    pub fn write_private(&self, path: &Path, overwrite: bool) -> Result<()> {
        if path.exists() && !overwrite {
            bail!("配置文件已存在：{}（使用 --force 覆盖）", path.display());
        }
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
            set_private_dir_mode(parent)?;
        }
        let serialized = toml::to_string_pretty(self)?;
        write_private_file(path, serialized.as_bytes())
    }
}

pub fn set_private_dir_mode(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

pub fn write_private_file(path: &Path, bytes: &[u8]) -> Result<()> {
    use std::io::Write;
    let mut opts = fs::OpenOptions::new();
    opts.create(true).truncate(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}
