# qqtui-onebot

基于 [qqtui](https://github.com/w568w/qqtui) 原生桥接协议实现的独立 **OneBot v11 (`aiocqhttp`)** 协议网关，用于将 AstrBot、NoneBot2 等机器人框架安全接入 Linux 官方桌面版 QQ。

## 设计特点

- **零底层发包 Hook，沿用 `qqtui` 完整隔离环境**：QQ 客户端在独立 `Xvfb` + 私有 `D-Bus` 中运行原版 Electron 主渲染进程，所有登录签名、安全验证（支持 `qqtui backend view` 临时 noVNC 扫码/过滑块）与文件传输均走官方原生接口。
- **进程外协议网关**：OneBot WebSocket/HTTP 网络栈、图片头尺寸解析与 SQLite 短消息 ID 映射均运行在独立 Rust 进程中，不在 QQ 进程内加载第三方网络库或监听端口。
- **TUI 与 Bot 共存**：可与 `qqtui` 终端界面同时连接同一个 `bridge.sock` 在线观察或人工介入。
- **原生安全合并转发**：基于官方 `multiForwardMsgWithComment` 支持 AstrBot 长回复折叠卡片（外层支持自定义显示名如 `AstrBot`，内层为机器人自身真实消息）。

## 快速接入 AstrBot

1. **启动 `qqtui` 后台宿主并完成登录**（需包含 `identity_metadata` 能力的 `qqtui` 版本）：
   ```bash
   qqtui backend start
   # 如需扫码或安全验证：
   qqtui backend view
   ```

2. **检查桥接状态**：
   ```bash
   cargo run --release -- status
   ```

3. **初始化配置并连接 AstrBot**（默认连接 `ws://127.0.0.1:6199/ws`）：
   ```bash
   cargo run --release -- init --ws-reverse ws://127.0.0.1:6199/ws --token "<你的Token>"
   cargo run --release -- run
   ```

4. **多账号支持**：
   ```bash
   qqtui-onebot --account 123456789 init --ws-reverse ws://127.0.0.1:6199/ws
   qqtui-onebot --account 123456789 run
   ```

## 配置说明

默认配置文件位于 `~/.config/qqtui-onebot/config.toml`（指定账号时位于 `~/.config/qqtui-onebot/accounts/<QQ号>/config.toml`）：

- `media.inbound_mode`：`"base64"`（默认，兼容跨机或 Docker 容器内运行的 AstrBot，单份预分配编码避免重复体积）或 `"file"`（同机同用户部署如树莓派时直接传递 `file://` 零拷贝路径）。
- `reverse_ws`：可配置一个或多个反向 WebSocket 目标地址（内置控制帧/API 响应高优先级通道，防止大图事件队头阻塞）。
- `server`：可选开启本地正向 HTTP POST 与正向 WebSocket 服务（默认关闭，开启后便于使用 `curl` / `wscat` 调试）。
- 内置性能优化：按群维度 15 分钟 TTL 成员缓存（含 5 秒冷却未命中自动补刷与 `no_cache` 穿透）及入站富媒体 `Semaphore(8)` 有界并发池。
