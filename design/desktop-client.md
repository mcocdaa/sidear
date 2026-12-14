# Sidear 客户端架构与接口契约设计（`sidear-io` / `desktop` / `web`）

> **对齐上游**：衔接 [client-server.md](client-server.md)（`codex/client-server-design`）、[app-api.md](app-api.md)（`codex/sidear-server`）与 [v0.3-reliability-and-hardening.md](v0.3-reliability-and-hardening.md)。
> **职责边界**：客户端范围严格限定在 `sidear-io/`、`desktop/`、`web/`；Python 服务端、ASR、音色分人、异常录音诊断接口、Docker 与配对认证由服务端统一定义并经显式契约对接。保持现有 `sidear-io` CLI 参数与面试启动脚本 100% 兼容。

---

## 1. 架构分层（通用与具体分离）

```mermaid
flowchart TB
    subgraph web["web/（唯一共享 Preact 前端，零额外运行时依赖）"]
        UI["实时字幕 · 故障横幅 · 质量/异常标记 · 说话人改标 · 移动端窄屏适配"]
        CTRL["桌面控制条（仅 HostBridge.isDesktopHost 时显示）"]
        CLIENT["SidearClient（桌面走原生代理与订阅 / 浏览器走同源 REST+WS+SSE）"]
        BRIDGE["HostBridge 接口（Browser 无操作 / Tauri invoke+event）"]
    end

    subgraph desktop["desktop/（单一 Tauri v2 工程：Windows 优先，保留 Linux / macOS）"]
        TAURI["Tauri Host（托盘驻留 · 本地凭据持久化 · 认证 REST/事件代理 · 遥测桥接）"]
    end

    subgraph io["sidear-io/（Rust 采音核心库 sidear_io + 薄 CLI 入口）"]
        RT["CaptureRuntime（双轨采音 · AEC3 · 音量遥测 · WS 上传 · EOS+关连接收尾）"]
        PROTO["protocol（MediaClient · AudioUploader · RawEventSubscriber）"]
        BE["OS Backend（windows.rs / linux.rs / macos.rs 占位）"]
    end

    CLI["现有 sidear-io CLI（兼容全部脚本）"] --> RT
    TAURI --> RT
    TAURI --> PROTO
    BRIDGE <-->|"Tauri IPC"| TAURI
    RT -->|"PCM16LE WS (?sample_rate=) + EOS + Close"| SRV["Sidear Server"]
    PROTO <-->|"Bearer HTTP / WS (/api/*, /ws/sessions/{id}/events)"| SRV
    CLIENT <-->|"浏览器同源 Cookie / HTTP / WS / SSE"| SRV
```

**三层解耦原则**：
1. **核心采音下沉为库（`sidear_io`）**：`sidear-io/src/lib.rs` 暴露与 UI/CLI 无关的采音引擎、设备枚举、双轨音量遥测与协议客户端；`sidear-io/src/main.rs` 退化为薄命令行外壳，确保 CLI 与桌面 App 行为完全同源。
2. **宿主机壳层极薄（`desktop/`）**：单一 Tauri v2 工程直接打包 `web/dist`，负责系统托盘、窗口关闭收进托盘、本地配置与原生 Bearer 凭据隔离、`CaptureRuntime` 生命周期管理、原生认证 REST/事件代理，以及托盘停止/退出时的 `audio.eos` + 音频 WS 关闭 + `POST /api/sessions/{id}/finish` 收尾。
3. **单一共享前端（`web/`）**：桌面 App、桌面浏览器与手机浏览器运行同一份编译产物。通过 `HostBridge` 能力探测自动区分环境——桌面模式经原生宿主代理 REST 与事件流且不触碰明文凭据；手机与普通浏览器隐藏本机设备与采音控制，通过同源 HttpOnly Cookie 聚焦实时字幕、故障横幅与授权范围内的操作。

---

## 2. 模块设计

### 2.1 `sidear-io/`：Rust 采音库提取与平台抽象

在 `sidear-io/Cargo.toml` 保留 `[[bin]] name = "sidear-io"` 同时新增 `[lib] name = "sidear_io"`，版本号与服务端保持一致（`0.3.1-rc.1`）：

- **设备枚举（`backend/mod.rs`、`windows.rs`、`linux.rs`、`macos.rs`）**：
  - 定义跨平台模型 `AudioDevice { id, name, kind: Loopback | Mic, is_default }` 与 `list_devices() -> Result<Vec<AudioDevice>, String>`。
  - **Windows**：在独立 COM MTA 线程执行 WASAPI `DeviceEnumerator`，列出 `Capture` 麦克风与 `Render` 播放设备并标注系统默认项，避免与 Tauri 主线程 STA 冲突。
  - **Linux**：调用 `pactl list short sources` 分类 `.monitor` 与输入源，工具缺失时优雅回退至 `default` / `@DEFAULT_MONITOR@`，继续保持零 `-dev` C 头文件构建依赖。
  - **macOS**：拆分独立模块 `backend/macos.rs` 实现同一后端接口签名（Phase 3 接入 ScreenCaptureKit / CoreAudio 前返回明确不支持提示），保证三端工程统一编译。
- **双轨实时音量遥测与运行态管理（`runtime.rs`）**：
  - `pcm16le_level(pcm: &[u8]) -> TrackLevel { rms: f32, peak: f32, active: bool }`（归一化 `0.0..=1.0`，零堆分配）。
  - `CaptureRuntime::start(options)` 启动采音、AEC3、WS 上传（`WS /ws/sessions/{id}/audio/{track}?role=<ambient|query>&sample_rate=<hz>`）、可选 `media.out` 播报、PTT 与故障卡上报，返回 `CaptureHandle`：
    - `telemetry()` 以约 12 Hz 推送 `TelemetrySnapshot`（`running`、`server_url`、`session_id`、`aec_active` 及 `sys`/`mic` 两路的 `enabled`/`state`/`rms`/`peak`/`active`/`error`）；
    - `stop().await` 立即停止采音、对活跃轨发送 `{"type":"eos"}`、主动完成音频 WS 关闭握手并等待上传任务收敛、安全归还音量 ducking 后退出。
- **协议、原生代理与事件订阅（`protocol.rs`）**：
  - `MediaClient` 与 `AudioUploader` / `EventSubscriber` / `RawEventSubscriber` 均通过 `ServerEndpoint::with_auth_token` 注入 `Authorization: Bearer <token>`（省略 `Origin` 头避免反向代理误判 CSWSH），零侵入兼容无鉴权本地服务。
  - `MediaClient::check_server()` 依次探测 `GET /api/health`、`GET /api/capabilities`（返回 `pairing` / `diagnostics` 布尔值，缺失或非 JSON 时降级为 `false`）与 `GET /api/sessions`。
  - `MediaClient::request_raw(method, path, body)` 严格校验服务端相对路径（拒绝 scheme/host/CRLF/`..` 走私，保留 base path 前缀）并返回 `ServerHttpResponse { status, ok, body?, text }`；`MediaClient::finish_session()` 封装 `POST /api/sessions/{id}/finish`（15s 超时）。
  - `RawEventSubscriber` 实现原生 Bearer 鉴权的 `GET /api/sessions/{id}/snapshot` → `WS /ws/sessions/{id}/events?since_seq={last_seq}` 自动重连循环（每次重连先拉新快照；遇到 `status == "finished"` 或 HTTP 401/403/404、WS 4401/4403/4404 时立即停止重连并上报终态）。
  - 严守契约：不在 `sidear-io/src/config.rs` 引入未在 `.env.example` 登记的 `SIDEAR_*` 环境变量。

### 2.2 `desktop/`：统一 Tauri v2 桌面工程

```text
desktop/
  src-tauri/
    Cargo.toml          # 依赖 sidear-io = { path = "../../sidear-io" }、tauri 2 (tray-icon)、tokio-util
    tauri.conf.json     # frontendDist = "../../web/dist", withGlobalTauri = true
    capabilities/default.json
    icons/              # 由 web/src/favicon.svg 生成的 PNG / ICO
    build.rs
    src/
      main.rs
      lib.rs            # 13 个 Tauri IPC 命令、独立 capture/events 锁、原生事件桥接、托盘与 finish 收尾
      settings.rs       # OS 应用配置目录 JSON 持久化（0600 原子写入，WebView 脱敏剥离 auth_token）
```

- **原生凭据隔离（`settings.rs`）**：
  - `DesktopConfig` 与 `web/src/hostBridge.ts` 字段完全一致，包含 `has_auth_token: bool`。
  - `load_client_config` 与 `save_client_config` 返回 `sanitize_for_webview()` 脱敏副本：`has_auth_token` 反映本机是否存有非空 token，**`auth_token` 恒为 `None`**，明文凭据绝不进入 WebView JS 状态、DOM 或日志。
  - `save_client_config` 在入参 `auth_token` 为 `None` 或空白时保留磁盘既有凭据，仅在传入非空新 token 时覆盖、或调用 `clear_desktop_auth` 显式清除；`resolve_auth_token(explicit, stored)` 使 `check_server`、`start_capture`、`server_request`、`subscribe_session_events` 与托盘 `/finish` 自动回退至原生存储的 Bearer token。
- **系统托盘与后台采音**：
  - 点击窗口关闭按钮默认隐藏窗口至托盘，不中断进行中的采音会话；
  - 托盘菜单提供「当前会话状态（空闲/采音中/重连中/故障）」、「显示/隐藏窗口」、「停止采音」、「退出」。
  - 托盘「停止采音」与「退出」（含 `RunEvent::ExitRequested`）严格按两步执行：① `CaptureHandle::stop().await` 发送双轨 `{"type":"eos"}` 并关闭两条音频 WS 连接；② 尽力调用 `POST /api/sessions/{id}/finish`（携带已停会话的 `server_url`/`session_id`/原生 token，若返回 HTTP 200 快照则广播 `sidear://session-snapshot`）；退出时同时清理原生事件订阅后退出。
  - WebView 点击「Stop」时仅调用 `stop_capture()` 完成 EOS + 音频 WS 关闭，再由前端直接调用 `POST /api/sessions/{id}/finish`，以便网络抖动时保留「Retry Finish」入口且避免双重 finish。
- **Tauri IPC 命令集（13 个命令 + 5 个原生事件）**：
  - `get_host_info()` -> `{ platform, version, supports_capture }`
  - `list_audio_devices()` -> `Vec<AudioDevice>`
  - `load_client_config()` / `save_client_config(config)` -> 脱敏后的 `DesktopConfig`（`auth_token: null`、`has_auth_token: bool`）
  - `check_server(server_url, auth_token?)` -> `ServerCheckResult { ok, version, sessions, pairing, diagnostics, error }`
  - `start_capture(config)` / `stop_capture()` / `get_capture_status()` -> `TelemetrySnapshot`（防重入单会话托管；发射 `sidear://telemetry` 与 `sidear://status`）
  - `server_request(server_url, auth_token?, method, path, body?)` -> `ServerHttpResponse { status, ok, body?, text }`（经 `MediaClient::request_raw` 代理所有认证 REST）
  - `subscribe_session_events(server_url, session_id, auth_token?)` / `unsubscribe_session_events()`（使用独立 `events` 锁，不阻塞采音启停；取消并等待旧订阅后启动 `RawEventSubscriber`，逐条转发 `sidear://session-snapshot`、`sidear://session-event`、`sidear://session-transport` `{ kind, detail }`）
  - `pair_desktop(server_url, code)` -> 无前置鉴权调用 `POST /api/pair`（`{"code"}`），2xx 含 `token` 时以 `0600` 原子持久化 `server_url` + `token` 并返回 `DesktopPairResult { role, session_id, device_id, paired: true }`（绝不回传 `token`）；非 2xx 返回用户可读错误且不修改既有凭据
  - `clear_desktop_auth()` -> 原子清除本地存储的 `auth_token`

### 2.3 `web/`：桌面 App 与移动端共享 Preact 界面

保持 `web/package.json` 零新增第三方运行时依赖（通过 Tauri `withGlobalTauri` 访问 `window.__TAURI__`，浏览器环境零负担）：

- **`web/src/hostBridge.ts`**：统一定义 13 命令 + 5 事件的 `HostBridge` 接口（含 `serverRequest`、`subscribeSessionEvents`、`unsubscribeSessionEvents`、`pairDesktop`、`clearDesktopAuth`、`subscribeNativeSession`），浏览器模式返回干净的只读降级实现。
- **桌面控制抽屉 / 状态栏（`web/src/DesktopControls.tsx`，仅 `isDesktopHost` 渲染）**：
  - 连接与配对：服务器地址、连通性及能力探测（`pairing` / `diagnostics`）、桌面一次性配对码兑换与「Clear auth」、移动端只读邀请链接生成（`/#pair=<code>` + 倒计时复制）；
  - 会话生命周期：新建会话默认生成唯一 `call-<uuid>`（失败重试复用同一 ID，409 核对快照且绝不自动接管）、按需勾选知情同意诊断采样（默认关闭且跨场不记忆）、停止时顺序执行 `stopCapture()` + `finishSession()`（失败展示「Retry Finish」）、结束后支持「Release session」调用 `DELETE /api/sessions/{id}`；
  - 双轨音量表与设备选择：原生语义 `<meter>` + `tabular-nums` 实时显示 `sys`/`mic` 音量与状态，支持设备刷新与 AEC3 开关。
- **移动端与窄屏响应式（`web/src/styles.css`、`index.html`、`main.tsx`）**：
  - 采用 `viewport-fit=cover`、`height: 100dvh`、安全区 `env(safe-area-inset-*)` 内边距与 `scroll-padding-bottom`；
  - `@media (pointer: coarse)` 下触控目标 `>= 44×44px`，桌面端保持紧凑 `>= 24×24px`；
  - 命名 CSS `@container` 查询与弹性换行工具栏，320px 宽屏下零水平溢出；窄屏优先展示实时字幕与顶部故障横幅，默认收起伴侣侧栏并支持一键滑出。
- **客户端连接、质量监测与配对（`web/src/client.ts`）**：
  - 桌面模式经 `HostBridge.serverRequest` 发起全部 REST、经 `HostBridge.subscribeSessionEvents` + `subscribeNativeSession` 接收快照与实时事件，浏览器模式走同源 `credentials: 'same-origin'` + WS/SSE；
  - 启动时检测 URL 片段 `#pair=<code>`，读取后立即调用 `history.replaceState` 清除片段并同源提交 `POST /api/pair` 获取 HttpOnly Cookie；
  - 支持 `GET /api/sessions/{id}/quality` 轮询、`POST /api/sessions/{id}/markers` 异常标记（仅在快照 `capabilities.diagnostics === true` 且具备 `permissions.flag_anomaly` 时显示，显式处理 409/410/429）及快照 `permissions` / `viewer_role` 只读裁剪。

---

## 3. 已对齐并接入的 4 项服务端接口契约（`app-api.md`）

客户端（`sidear-io`、`desktop`、`web`）已与 `codex/sidear-server:design/app-api.md` 的 4 项核心契约完成对齐并全链路接入：

1. **鉴权隔离、原生事件订阅与双端配对流**：
   - **桌面端**：原生进程在全部 HTTP 与 WS 握手中携带 `Authorization: Bearer <token>`（省略 `Origin` 避免反代 CSWSH 拦截）；WebView 绝不持有或写入明文凭据（`load_client_config`/`save_client_config` 剥离 `auth_token` 仅返回 `has_auth_token`）。桌面所有 REST 经 `server_request` 代理，实时字幕与状态经 `subscribe_session_events`（`RawEventSubscriber`：`GET /snapshot` → `WS /ws/sessions/{id}/events?since_seq={last_seq}`）转发至页面。
   - **桌面配对**：`pair_desktop` 无前置鉴权调用 `POST /api/pair`（`{"code"}`），将返回的 `token` 与 `server_url` 以 `0600` 原子写入本机配置，不向 WebView 暴露 `token`；支持 `clear_desktop_auth` 清除。
   - **手机配对**：已授权桌面调用 `POST /api/sessions/{id}/invites` 生成两分钟一次性链接 `/#pair=<code>`；手机端打开后读取并立即从地址栏清除 `#pair=`，同源提交 `POST /api/pair` 由服务端签发 HttpOnly Cookie；401 提示重新配对，403 提示只读无权访问。
2. **会话生命周期（UUID 新建、409 不接管、EOS + 关连接 + `/finish`、释放）**：
   - **探测与建会**：`GET /api/health` + `GET /api/capabilities`（`pairing`、`diagnostics`）+ `GET /api/sessions`；新建会话调用 `POST /api/sessions`（`{"session_id":"call-<uuid>","diagnostics":false|true}`），每次开始生成新 UUID，瞬态错误重试复用同一 ID；遇到 `409 Conflict` 仅读取 `GET /api/sessions/{id}/snapshot` 提示冲突，**禁止自动接管其他会话**。采音前校验快照 `status == "running"` 且 `asr_mode != "none"`。
   - **采样率与收尾**：上传连接携带实际采样率 `WS /ws/sessions/{id}/audio/{track}?role=<role>&sample_rate=<hz>`；结束时严格按顺序对活跃轨发送 `{"type":"eos"}` → 主动关闭两条音频 WS 并等待关闭完成 → 调用可重试的 `POST /api/sessions/{id}/finish` 等待最终快照（Web 端支持 Retry Finish，托盘停止/退出由原生宿主兜底调用并广播 `sidear://session-snapshot`）；收到 `status == "finished"` 后停止事件重连，用户确认后可调用 `DELETE /api/sessions/{id}` 释放服务端内存（已归档文件保留）。
3. **质量监测与知情同意诊断标记**：
   - **默认关闭、知情同意**：`diagnostics` 默认 `false`；仅在服务端 `GET /api/capabilities` 宣告 `diagnostics: true` 且用户在新建会话时显式勾选知情同意后发送 `diagnostics: true`，不跨场次记忆。
   - **质量轮询与手动标记**：通过 `GET /api/sessions/{id}/quality` 展示各轨活跃度、`failures`、`stalled` 与 `markers` 状态，并承接服务端 `alert-asr-gap-{track}` 缺段提示卡；手动标记按钮仅在快照返回 `capabilities.diagnostics === true` 且 `permissions.flag_anomaly` 允许时展示，请求 `POST /api/sessions/{id}/markers`（遵循快照 `capabilities.diagnostics_path` 相对路径），追踪 `202 pending -> saved/failed` 并明确反馈 `409`（未开启/已结束/无音频）、`410`（超过 15s 过期）与 `429`（超限）。
4. **共享链接只读权限信号**：
   - 前端依据快照 `permissions`（`edit_speakers`、`send_input`、`flag_anomaly`）与 `viewer_role === "viewer"` 裁剪交互与客户端守卫：只读手机端隐藏说话人改标、提问输入、异常标记、导出、邀请分享与释放入口，且只允许访问本场 `snapshot`、`transcript` 与 `events`，禁止请求列表、音频、卡片写入或写接口。

---

## 4. 验收标准

1. **CLI 零回归**：`sidear-io` 全部原有命令行参数、环境变量、单测（含 Windows MSVC `cargo check` / `cargo clippy`）与面试启动脚本行为 100% 保持不变。
2. **三端工程可编译**：`desktop/src-tauri` 在 Linux 下通过 `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test`，并交叉通过 Windows `x86_64-pc-windows-msvc` 的 `cargo check` 与 `cargo clippy`。
3. **共享前端与契约全绿**：`web/` 通过 `npm run lint`（严格零 emoji / 合规 SVG）、`npm run typecheck`、`npm test`（连续两轮）与 `npm run build`；Python `tests/test_contracts.py` 与 `git merge-tree` 对 `codex/asr-stability` 保持零冲突。
