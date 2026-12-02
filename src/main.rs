use anyhow::Result;
use clap::{Parser, Subcommand};
use qqtui_onebot::{
    bridge::{BridgeClient, probe_status},
    config::{AppPaths, Config, ReverseWsConfig},
    network::run_gateway,
    onebot::OneBotEngine,
    store::Store,
};
use std::{path::PathBuf, sync::Arc};
use tokio::sync::watch;

#[derive(Parser)]
#[command(version, about = "基于 qqtui 原生桥接层的安全 OneBot v11 协议网关")]
struct Cli {
    /// 指定绑定的 QQ 号（留空则连接默认 qqtui 宿主）
    #[arg(long, global = true)]
    account: Option<String>,
    /// 自定义配置文件路径
    #[arg(short, long, global = true)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    /// 启动常驻 OneBot v11 网关服务（默认命令）
    Run {
        /// 临时覆盖反向 WebSocket 地址（例如 ws://127.0.0.1:6199/ws）
        #[arg(long)]
        ws_reverse: Option<String>,
        /// 临时覆盖鉴权 Token
        #[arg(long)]
        token: Option<String>,
    },
    /// 生成默认配置文件（0600 权限）
    Init {
        /// 反向 WebSocket 地址（默认对接 AstrBot 的 ws://127.0.0.1:6199/ws）
        #[arg(long, default_value = "ws://127.0.0.1:6199/ws")]
        ws_reverse: String,
        /// 鉴权 Token
        #[arg(long, default_value = "")]
        token: String,
        /// 覆盖已存在的配置文件
        #[arg(long)]
        force: bool,
    },
    /// 检查目标 qqtui-host 桥接连通性与协议能力
    Status,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let paths = AppPaths::discover(cli.account.as_deref(), cli.config.as_deref())?;

    match cli.command.unwrap_or(Commands::Run {
        ws_reverse: None,
        token: None,
    }) {
        Commands::Init {
            ws_reverse,
            token,
            force,
        } => {
            let mut cfg = Config::default();
            if let Some(acc) = &cli.account
                && acc != "default"
            {
                cfg.account = acc.clone();
            }
            cfg.reverse_ws = vec![ReverseWsConfig {
                enable: true,
                url: ws_reverse,
                token,
                ..Default::default()
            }];
            cfg.write_private(&paths.config_file, force)?;
            println!("已生成配置文件：{}", paths.config_file.display());
            Ok(())
        }
        Commands::Status => {
            let cfg = Config::load_or_default(&paths.config_file)?;
            let socket = paths.resolve_bridge_socket(&cfg, cli.account.as_deref())?;
            println!("配置文件：{}", paths.config_file.display());
            println!("桥接 Socket：{}", socket.display());
            let status = probe_status(&socket).await?;
            println!("{}", serde_json::to_string_pretty(&status)?);
            let has_meta = status.capabilities.iter().any(|c| c == "identity_metadata");
            if !has_meta {
                anyhow::bail!(
                    "警告：宿主尚未包含 `identity_metadata` 能力，请更新 qqtui 分支后重启宿主"
                );
            }
            Ok(())
        }
        Commands::Run { ws_reverse, token } => {
            paths.ensure_dirs()?;
            let mut cfg = Config::load_or_default(&paths.config_file)?;
            if let Some(url) = ws_reverse {
                cfg.reverse_ws = vec![ReverseWsConfig {
                    enable: true,
                    url,
                    token: token.clone().unwrap_or_default(),
                    ..Default::default()
                }];
            } else if let Some(tok) = token {
                for rws in &mut cfg.reverse_ws {
                    rws.token = tok.clone();
                }
            }

            let socket = paths.resolve_bridge_socket(&cfg, cli.account.as_deref())?;
            let expected_account = cli
                .account
                .clone()
                .filter(|a| !a.is_empty() && a != "default")
                .or_else(|| (!cfg.account.is_empty()).then(|| cfg.account.clone()));

            tracing::info!(
                socket = %socket.display(),
                config = %paths.config_file.display(),
                "启动 qqtui-onebot 网关"
            );

            let store = Store::open(&paths.state_dir.join("state.sqlite3"))?;
            let bridge = BridgeClient::new(socket, expected_account)
                .with_active_account_file(paths.qqtui_state_dir.join("active-account.json"));

            let (shutdown_tx, shutdown_rx) = watch::channel(false);
            bridge.spawn_supervisor(shutdown_rx.clone());

            let engine = Arc::new(OneBotEngine::new(cfg, paths, store, bridge)?);

            let signal_tx = shutdown_tx.clone();
            tokio::spawn(async move {
                let mut sigterm =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                        .expect("监听 SIGTERM 失败");
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = sigterm.recv() => {}
                }
                tracing::info!("收到退出信号，正在关闭网关...");
                let _ = signal_tx.send(true);
            });

            run_gateway(engine, shutdown_rx).await
        }
    }
}
