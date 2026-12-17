# Sidear 客户端架构与接口契约设计（`sidear-io` / `desktop` / `web`）

> **文档归属（AI 派生实现）**：界面体验与产品形态基准以[用户设计](user-design.md)为准；本文件定义客户端侧技术架构与协议接入，并衔接 [app-api.md](app-api.md)、[server-boundaries.md](server-boundaries.md) 与 [设计文档索引](README.md)。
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
        TAURI["Tauri Host（托盘驻留 · 源绑定原生凭据 · 认证 REST/事件代理 · 遥测桥接）"]
    end

    subgraph io["sidear-io/（Rust 采音核心库 sidear_io + 薄 CLI 入口）"]
        RT["CaptureRuntime（双轨采音 · AEC3 · 音量遥测 · WS 上传 · EOS+关连接收尾）"]
        PROTO["protocol（MediaClient · AudioUploader · RawEventSubscriber）"]
        BE["OS Backend（windows.rs / linux.rs / macos.rs 占位）"]
    end

    CLI["现有 sidear-io CLI（兼容全部脚本）"] --> RT
    TAURI --> RT
    TAURI --> PROTO
    BRIDGE <-->|"Tauri IPC（零明文 token）"| TAURI
    RT -->|"PCM16LE WS (?role=&sample_rate=) + EOS + Close"| SRV["Sidear Server"]
    PROTO <-->|"源绑定 Bearer HTTP / WS (/api/*, /ws/sessions/{id}/events)"| SRV
    CLIENT <-->|"浏览器同源 Cookie / HTTP / WS / SSE"| SRV
```

**三层解耦与单一路径原则**：
1. **核心采音下沉为库（`sidear_io`）**：`sidear-io/src/lib.rs` 暴露与 UI/CLI 无关的采音引擎、设备枚举、双轨音量遥测与协议客户端；`sidear-io/src/main.rs` 退化为薄命令行外壳，确保 CLI 与桌面 App 行为完全同源。
2. **宿主机壳层极薄（`desktop/`）**：单一 Tauri v2 工程直接打包 `web/dist`，负责系统托盘、窗口关闭收进托盘、**源绑定（`paired_server_url`）原生 Bearer 凭据隔离**、`CaptureRuntime` 生命周期管理、原生认证 REST/事件代理（带原子替换与代际守卫），以及托盘停止/退出时的 `audio.eos` + 音频 WS 关闭 + `POST /api/sessions/{id}/finish` 收尾。
3. **单一共享前端（`web/`）**：桌面 App、桌面浏览器与手机浏览器运行同一份编译产物。通过 `HostBridge` 能力探测自动区分环境——桌面模式经原生宿主代理 REST 与事件流、仅通过原生配对码鉴权（WebView 永不接触明文凭据）、每次 Start 始终创建新 UUID 会话；手机与普通浏览器隐藏本机设备与采音控制，通过同源 HttpOnly Cookie 聚焦实时字幕、故障横幅与授权范围内的操作。

---

### 桌面构建与验收

Tauri CLI 在前端工程根目录 `desktop/` 执行开发和构建命令，两者都通过 `../web` 使用共享前端。Tauri 按配置所在的 `desktop/src-tauri/` 解析 `frontendDist`，将 `../../web/dist` 嵌入安装包。任一命令失败即停止，不使用旧产物兜底。契约测试从两个基准目录解析并核对目标。

日常提交与 PR 的 CI（`.github/workflows/ci.yml`）仅执行快速代码、格式化、Clippy 与单元测试，不构建 Docker 镜像或桌面安装包。Windows x64 NSIS 安装包构建归入统一 CD/Release 流水线（`.github/workflows/release.yml`，仅在推送 `v*` 标签或手动 `workflow_dispatch` 时触发）：先通过版本一致性与全量检查门禁，再在独立只读作业中从锁文件构建 NSIS 并执行内嵌资源原生测试，仅产出单个安装包与对应 SHA-256 校验文件（手动触发仅上传 14 天构建产物；`v*` 标签由独立 `publish-release` 作业随 `sidear-io` 二进制一并发布至 GitHub Release）。安装、WebView2、托盘、真实设备切换、回声和插话由 Windows 真机另行验收。

### 多端本机构建

采音端与桌面端共用仓库根目录的 [Cargo 配置](../.cargo/config.toml)。在仓库内启动 Cargo 时，每次构建默认最多并行两个编译任务，给同时工作的编辑器和服务留出内存。已有命令无需更改。这个默认值也适用于在仓库内启动的 CI 构建，专用构建机可用 `CARGO_BUILD_JOBS` 或 `--jobs` 覆盖。

每个 Cargo 进程单独计数。多工作区同时构建时并行数会叠加，链接器和测试进程也可自行启动线程。共享机器上依次执行大型构建，内存紧张时用 `cargo check --locked --jobs 1`。若有内存分配失败，先停止安排新构建，确认资源恢复后再试。运行时采音、回声消除和转写不读取该配置。

### 释放会话与实时阅读

- Stop 后保留本场，允许重开窗口查看、导出。Release 只对桌面当前已结束的非默认会话开放。先通过客户端删除该场，成功后由原生配置存储将已保存的会话 ID 改回 `default`，保留设备和配对。客户端通过同一个 `reconfigure` 更新订阅与界面。未保存的设备选择留在草稿中。释放不触发采音。
- 删除失败保留现场并显示错误。若删除已成功但写入偏好失败，允许重试释放同一场，只有该删除请求返回 404 时可视为已删除。普通读取、鉴权失败和其他会话仍按原契约报错。
- 字幕默认跟随最新一句。在绘制前更新滚动位置，延后到达的滚动通知和新增字幕造成的高度变化不能暂停跟随。用户向上翻看时保持阅读位置，回到底部、点击 Back to live 或切换会话时恢复跟随。
- 用双轨密集字幕复测。检查自动跟随、上翻、恢复，释放后重开不再请求旧场，保存失败可重试且不会删除默认会话。无需修改服务端协议或迁移配置格式。

## 2. 模块设计

### 2.1 `sidear-io/`：Rust 采音库提取与平台抽象

在 `sidear-io/Cargo.toml` 保留 `[[bin]] name = "sidear-io"` 同时新增 `[lib] name = "sidear_io"`，版本号与服务端保持一致：

- **设备枚举（`backend/mod.rs`、`windows.rs`、`linux.rs`、`macos.rs`）**：
  - 定义跨平台模型 `AudioDevice { id, name, kind: Loopback | Mic, is_default }` 与 `list_devices() -> Result<Vec<AudioDevice>, String>`。
  - **Windows**：在独立 COM MTA 线程执行 WASAPI `DeviceEnumerator`，列出 `Capture` 麦克风与 `Render` 播放设备并标注系统默认项，避免与 Tauri 主线程 STA 冲突。
  - **Linux**：调用 `pactl list short sources` 分类 `.monitor` 与输入源，工具缺失时优雅回退至 `default` / `@DEFAULT_MONITOR@`，继续保持零 `-dev` C 头文件构建依赖。
  - **macOS**：拆分独立模块 `backend/macos.rs` 实现同一后端接口签名（Phase 3 接入 ScreenCaptureKit / CoreAudio 前返回明确不支持提示），保证三端工程统一编译。
- **双轨实时音量遥测与运行态管理（`runtime.rs`）**：
  - `pcm16le_level(pcm: &[u8]) -> TrackLevel { rms: f32, peak: f32, active: bool }`（归一化 `0.0..=1.0`，零堆分配）。
  - `CaptureRuntime::start(options)` 启动采音、AEC3、单一规范路径 WS 上传（`ServerEndpoint::audio_ws_url(track, role, sample_rate)` -> `WS /ws/sessions/{id}/audio/{track}?role=<ambient|query>&sample_rate=<hz>` 与 `AudioUploader::spawn(endpoint, track, role, sample_rate, cancel)`）、可选 `media.out` 播报、PTT 与故障卡上报，返回 `CaptureHandle`：
    - `telemetry()` 以约 12 Hz 推送 `TelemetrySnapshot`（`running`、`server_url`、`session_id`、`aec_active` 及 `sys`/`mic` 两路的 `enabled`/`state`/`rms`/`peak`/`active`/`error`）；
    - `stop().await` 立即停止采音、对活跃轨发送 `{"type":"eos"}`、主动完成音频 WS 关闭握手并等待上传任务收敛、安全归还音量 ducking 后退出。
- **协议、原生代理与事件订阅（`protocol.rs`）**：
  - `MediaClient` 与 `AudioUploader` / `EventSubscriber` / `RawEventSubscriber` 均通过 `ServerEndpoint::with_auth_token` 注入 `Authorization: Bearer <token>`（省略 `Origin` 头避免反向代理误判 CSWSH），零侵入兼容无鉴权本地服务。
  - `MediaClient::check_server()` 严格按 `app-api.md` 探测 `GET /api/health`、`GET /api/capabilities`（解析 JSON `{ pairing, diagnostics }`）与 `GET /api/sessions`（当 `pairing == true` 且返回 401 时仍返回 `ok: true, pairing: true, sessions: []` 以引导桌面配对）。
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
      lib.rs            # 13 个单一路径 Tauri IPC 命令、独立 capture/events 锁 + AtomicU64 代际守卫、托盘与 finish 收尾
      settings.rs       # 私有 PersistedConfig（0600 原子写入，含 auth_token + paired_server_url）与 WebView DesktopConfig 严格隔离
```

- **原生单一路径凭据隔离与源绑定（`settings.rs`）**：
  - 磁盘私有模型 `PersistedConfig`（`0600` 原子写入）保存 `auth_token: Option<String>` 与 `paired_server_url: Option<String>` 及用户偏好；WebView 契约模型 `DesktopConfig` **完全不包含 `auth_token` 字段**，仅暴露 `{ server_url, session_id, has_auth_token, paired_server_url, sys, mic, sys_device, mic_device, aec, play, ptt, ptt_key, duck }`。
  - `server_origin_key(raw_url)` 提取小写规范源键 `scheme://host:effective_port`（自动归一化默认端口 `http:80` / `https:443` 与 `ws`/`wss` 协议）；`resolve_token_for_server(target_url, persisted)` **仅当** `server_origin_key(target_url)` 与 `server_origin_key(paired_server_url)` 一致时才返回 `Some(token)`，任何跨主机、跨端口、跨协议或缺失 `paired_server_url` 的请求一律失败关闭返回 `None`。
  - `check_server`、`server_request`、`subscribe_session_events`、`start_capture` 与托盘停止/退出 `finish_session` 全部统一调用 `resolve_token_for_server`，彻底杜绝切换服务器地址时的跨服务器 Bearer token 泄露。
  - `save_client_config` 仅更新非敏感偏好设置（`server_url`、`session_id`、设备与音频开关），原样保留磁盘上的 `auth_token` 与 `paired_server_url`（忽略 WebView 传入的认证状态字段）；仅 `pair_desktop` 可原子写入 `paired_server_url` + `auth_token`，仅 `clear_desktop_auth` 可原子清除两者。
- **原子事件订阅与代际守卫（`lib.rs`）**：
  - `subscribe_session_events` 在 `state.events.lock().await` 下先原子递增 `AtomicU64` 订阅代际（`event_gen`），再取消并等待旧 `RawEventSubscriber` 及转发任务退出，随后启动新订阅；`unsubscribe_session_events` 同样在锁内递增 `event_gen` 并清理旧订阅。
  - 转发任务在每次 `emit("sidear://session-*")` 前校验 `event_gen == my_gen`，确保已替换或拆毁的旧订阅绝不会发出迟到的快照、事件或 transport 帧。
- **系统托盘与后台采音**：
  - 点击窗口关闭按钮默认隐藏窗口至托盘，不中断进行中的采音会话；
  - 托盘菜单提供「当前会话状态（空闲/采音中/重连中/故障）」、「显示/隐藏窗口」、「停止采音」、「退出」。
  - 托盘「停止采音」与「退出」（含 `RunEvent::ExitRequested`）严格按两步执行：① `CaptureHandle::stop().await` 发送双轨 `{"type":"eos"}` 并关闭两条音频 WS 连接；② 尽力按源绑定凭据调用 `POST /api/sessions/{id}/finish`（若返回 HTTP 200 快照则广播 `sidear://session-snapshot`）；退出时同时清理原生事件订阅后退出。
  - WebView 点击「Stop」时仅调用 `stop_capture()` 完成 EOS + 音频 WS 关闭，再由前端直接调用 `POST /api/sessions/{id}/finish`，以便网络抖动时保留「Retry Finish」入口且避免双重 finish。
- **Tauri IPC 命令集（13 个命令 + 5 个原生事件，全部移除 `auth_token` 参数）**：
  - `get_host_info()` -> `{ platform, version, supports_capture }`
  - `list_audio_devices()` -> `Vec<AudioDevice>`
  - `load_client_config()` / `save_client_config(config: DesktopConfig)` -> `DesktopConfig`（无 `auth_token` 字段，仅返回 `has_auth_token: bool` 与 `paired_server_url: string | null`）
  - `check_server(server_url)` -> `ServerCheckResult { ok, version, sessions, pairing, diagnostics, error }`
  - `start_capture(config: DesktopConfig)` / `stop_capture()` / `get_capture_status()` -> `TelemetrySnapshot`（防重入单会话托管；发射 `sidear://telemetry` 与 `sidear://status`）
  - `server_request(server_url, method, path, body?)` -> `ServerHttpResponse { status, ok, body?, text }`（经 `MediaClient::request_raw` 代理所有源绑定认证 REST）
  - `subscribe_session_events(server_url, session_id)` / `unsubscribe_session_events()`（独立 `events` 锁原子替换 + `AtomicU64` 代际守卫，逐条转发 `sidear://session-snapshot`、`sidear://session-event`、`sidear://session-transport` `{ kind, detail }`）
  - `pair_desktop(server_url, code)` -> 无前置鉴权调用 `POST /api/pair`（`{"code"}`），2xx 含 `token` 时以 `0600` 原子持久化 `server_url` + `paired_server_url` + `auth_token` 并返回 `DesktopPairResult { role, session_id, device_id, paired: true }`（绝不回传 `token`）；非 2xx 返回用户可读错误且不修改既有凭据
  - `clear_desktop_auth()` -> 原子清除本地存储的 `auth_token` 与 `paired_server_url`

### 2.3 `web/`：桌面 App 与移动端共享 Preact 界面

保持 `web/package.json` 零新增第三方运行时依赖（通过 Tauri `withGlobalTauri` 访问 `window.__TAURI__`，浏览器环境零负担），按职责划分为 `main.tsx` / `styles.css` 顶层入口 + `components/`（UI 组件）+ `lib/`（通信、宿主桥接、音频播放、浮层与滚动工具）+ `state/`（状态机与单测）：

- **`web/src/lib/hostBridge.ts`**：统一定义 13 命令 + 5 事件的单一路径 `HostBridge` 接口（`DesktopConfig` 与全部命令签名均不含 `auth_token` / `authToken`，暴露 `has_auth_token` 与 `paired_server_url`），浏览器模式返回干净的只读降级实现。
- **人类界面实现映射（严格承接[用户设计 · 人类界面基准](user-design.md#5-人类界面与交互设计基准)）**：
  - **视觉样式与中性色板（`styles.css`）**：亮色画布 `#fafafa` / 表面 `#ffffff`，暗色中性炭黑 `#0f1115` / 表面 `#171a21`，单强调色 `#4f46e5` / `#818cf8`，统一圆角（卡片 `14px`、按钮 `9px`）与克制 1px 细线。
  - **音频来源 SVG 与液面音量指示（`components/audioSources.tsx`、`components/icons.tsx`）**：以可扩展来源元数据映射 `sys`/`mic`/`file` 与未来轨道的颜色和 SVG，在图标内按实时音量（`0.0..1.0`）做自底向上液面填充与发光；多轨并发未定稿字幕以独立灰色流式填充条呈现。
  - **顶栏、单设置抽屉与对话侧栏（`main.tsx`、`components/DesktopControls.tsx`、`components/CompanionRail.tsx`、`components/SpeakerDialog.tsx`）**：顶栏严格单行（桌面采音组 + 3 个 `36×36px` 图标：专注模式、AI 侧栏、统一 `Settings` 抽屉）；异常标记就近放在字幕行与来源详情中；全部配置与共享/导出/释放收敛于单一右侧滑出 `Settings` 抽屉；AI 侧栏采用对话流 + 底部输入框。
  - **原生顶层 Tooltip、Popover 与 Toast（`lib/overlay.ts`）**：零依赖 `popover="manual"` / `popover="auto"` 驱动防裁切提示、来源详情卡片与轻反馈 Toast（模态框开启时抑制背景 Toast，支持 `ariaNotify()` 降级，故障仍走顶部常驻告警横幅）。
- **桌面采音控制与会话生命周期（`web/src/components/DesktopControls.tsx`，统一承载桌面与通用设置抽屉）**：
  - 单一路径原生配对：服务器地址、连通性及能力探测（`pairing` / `diagnostics`）、仅支持桌面一次性配对码兑换（`pairDesktop`）与「Clear auth」（`clearDesktopAuth`），清晰展示 `has_auth_token` 及 `paired_server_url` 是否与当前 `server_url` 匹配，不提供手动输入明文 Bearer token 入口；支持移动端只读邀请链接生成（`/#pair=<code>` + 倒计时复制）。
  - 单一路径新建 UUID 会话生命周期：移除 `'existing'` 会话切换模式与无参 `createSession()`（`createSession(sessionId, options?)` 强制要求显式非空 `sessionId`），每次点击 **Start** 始终生成唯一 `call-<uuid>`（仅在该次启动遇瞬态网络失败重试时复用同一待建 UUID，`409 Conflict` 绝不自动接管）、按需勾选知情同意诊断采样（默认关闭且跨场不记忆）、采音前严格校验快照 `status === "running"` 且非空 `asr_mode !== "none"`；**Stop** 顺序执行 `stopCapture()` + `finishSession()`（失败展示「Retry Finish」）、结束后支持「Release session」调用 `DELETE /api/sessions/{id}`；无论通过界面 Stop 还是托盘 Stop 结束，再次点击 Start 均自然新建全新 UUID 会话。
  - 双轨音量表与设备选择：原生语义 `<meter>` + `tabular-nums` 实时显示 `sys`/`mic` 音量与状态，支持设备刷新与 AEC3 开关。
- **移动端与窄屏响应式（`web/src/styles.css`、`index.html`、`main.tsx`）**：
  - 采用 `viewport-fit=cover`、`height: 100dvh`、安全区 `env(safe-area-inset-*)` 内边距与 `scroll-padding-bottom`；
  - `@media (pointer: coarse)` 下触控目标 `>= 44×44px`，桌面端保持紧凑 `>= 24×24px`；
  - 命名 CSS `@container` 查询与弹性换行工具栏，320px 宽屏下零水平溢出；窄屏优先展示实时字幕与顶部故障横幅，默认收起伴侣侧栏并支持一键滑出。
- **客户端连接、质量监测与配对（`web/src/lib/client.ts`、`web/src/state/store.ts`、`web/src/main.tsx`）**：
  - 桌面模式经 `HostBridge.serverRequest` 发起全部 REST、经串行化队列（`nativeSubQueue` + `gen` 守卫）调度 `HostBridge.subscribeSessionEvents` + `subscribeNativeSession` 接收快照与实时事件（重连/切换会话直接调用原子替换的 `subscribeSessionEvents`，不在之前竞态触发 `unsubscribeSessionEvents`，仅在真正卸载/停止时调用 `unsubscribeSessionEvents`）；浏览器模式走同源 `credentials: 'same-origin'` + WS/SSE，在 WS 正常/异常关闭（含正常关闭码 `1000`）或 SSE EOF/断开时拉取一次 `/snapshot`，若 `status === "finished"` 则应用终态快照并立即停止重连循环。
  - 浏览器配对统一路径：启动时 `#pair=<code>` 片段与页面内手动输入配对码共用同一兑换与 URL 持久化流程——`#pair=` 在提交 `POST /api/pair` 前即经 `history.replaceState` 立即剥离，兑换成功后统一调用 `history.replaceState` 将 `?session=<session_id>` 写入浏览器地址栏（保留 `api`/`lang` 等非敏感查询参数，大小写无关剥离 `pair`/`code`/`token`/`auth`/`access_token` 及全部 `#hash`，绝不将配对码或 token 写入 URL），保证刷新页面时直接经 HttpOnly Cookie 恢复已配对会话而非回退到 `default`（403）。
  - 支持 `GET /api/sessions/{id}/quality` 轮询与固定规范端点 `POST /api/sessions/{id}/markers` 异常标记（显式处理 409/410/429），并按显式默认拒绝策略独立执行快照权限信号 `permissions.{edit_speakers, send_input, flag_anomaly}` 与 `viewer_role === "viewer"` 只读裁剪。

---

## 3. 已对齐并接入的 4 项服务端接口契约（`app-api.md`）

客户端（`sidear-io`、`desktop`、`web`）已与 [app-api.md](app-api.md) 的 4 项核心契约完成对齐并全链路接入单一路径实现：

1. **源绑定鉴权隔离、原生事件订阅与双端配对流**：
   - **桌面端**：原生进程仅在请求目标与 `paired_server_url` 同源（`scheme://host:effective_port`）时携带 `Authorization: Bearer <token>`（省略 `Origin` 避免反代 CSWSH 拦截）；WebView 绝不持有、传入或接收明文凭据（`DesktopConfig` 与全部 IPC 命令无 `auth_token` 字段/参数，仅暴露 `has_auth_token` 与 `paired_server_url`）。桌面所有 REST 经 `server_request` 代理，实时字幕与状态经原子替换 + `AtomicU64` 代际守卫的 `subscribe_session_events`（`RawEventSubscriber`：`GET /snapshot` → `WS /ws/sessions/{id}/events?since_seq={last_seq}`）转发至页面。
   - **桌面配对**：`pair_desktop(server_url, code)` 无前置鉴权调用 `POST /api/pair`（`{"code"}`），将返回的 `token` 与 `paired_server_url` / `server_url` 以 `0600` 原子写入本机 `PersistedConfig`，绝不向 WebView 暴露 `token`；`clear_desktop_auth()` 原子清除两者；`save_client_config()` 保持两者原样不动。
   - **手机 / 浏览器配对**：已授权桌面调用 `POST /api/sessions/{id}/invites` 生成两分钟一次性链接 `/#pair=<code>`；手机端打开 `#pair=` 或在页面内手动输入配对码共用同一兑换路径——`#pair=` 先于 `POST /api/pair` 从地址栏清除，服务端签发 HttpOnly Cookie 后通过 `history.replaceState` 持久化 `?session=<session_id>`（保留非敏感查询参数、剥离所有敏感参数与 `#hash`），确保刷新页面自动恢复当前已配对会话；401 提示重新配对，403 提示只读无权访问。
2. **会话生命周期（纯新 UUID 建会、409 不接管、EOS + 关连接 + `/finish`、终态停连与释放）**：
   - **探测与建会**：`GET /api/health` + `GET /api/capabilities`（严格 JSON `{ pairing, diagnostics }`）+ `GET /api/sessions`；桌面端无 `'existing'` 接管模式且无无参 `createSession()`，每次 Start 显式传入唯一 `session_id` 调用 `POST /api/sessions`（`{"session_id":"call-<uuid>","diagnostics":false|true}`，瞬态错误重试复用同一待建 ID）；遇到 `409 Conflict` 仅读取 `GET /api/sessions/{id}/snapshot` 提示冲突，**禁止自动接管其他会话**。采音前严格校验 HTTP 快照存在 `status === "running"` 且非空 `asr_mode !== "none"`。
   - **采样率、收尾与终态停连**：上传连接携带实际采样率 `WS /ws/sessions/{id}/audio/{track}?role=<role>&sample_rate=<hz>`；结束时严格按顺序对活跃轨发送 `{"type":"eos"}` → 主动关闭两条音频 WS 并等待关闭完成 → 调用可重试的 `POST /api/sessions/{id}/finish` 等待最终快照（Web 端支持 Retry Finish，托盘停止/退出由原生宿主按源绑定凭据兜底调用并广播 `sidear://session-snapshot`）；桌面端 `RawEventSubscriber` 收到 `status == "finished"` 后停止重连，浏览器端在 WS 关闭（含正常关闭 `1000`）或 SSE EOF/断开时拉取一次 `/snapshot` 并在 `status === "finished"` 时应用终态并停止重连；用户确认后可调用 `DELETE /api/sessions/{id}` 释放服务端内存（已归档文件保留）；无论由界面还是托盘结束，再次 Start 均直接创建全新 UUID 会话。
3. **质量监测与知情同意诊断标记**：
   - **默认关闭、知情同意**：`diagnostics` 默认 `false`；仅在服务端 `GET /api/capabilities` 宣告 `diagnostics: true` 且用户在新建会话时显式勾选知情同意后发送 `diagnostics: true`，不跨场次记忆。
   - **质量轮询与手动标记**：通过 `GET /api/sessions/{id}/quality` 展示各轨活跃度、`failures`、`stalled` 与 `markers` 状态，并承接服务端 `alert-asr-gap-{track}` 缺段提示卡；手动标记按钮仅在快照返回 `capabilities.diagnostics === true` 且 `permissions.flag_anomaly === true` 时展示，统一请求规范端点 `POST /api/sessions/{id}/markers`，追踪 `202 pending -> saved/failed` 并明确反馈 `409`（未开启/已结束/无音频）、`410`（超过 15s 过期）与 `429`（超限）。
4. **独立权限与共享链接只读裁剪**：
   - 服务端所有 HTTP 快照显式返回 `status`、`asr_mode`、`permissions` 与 `capabilities`；前端按默认拒绝原则独立解析并执行 `permissions.edit_speakers`、`permissions.send_input`、`permissions.flag_anomaly`（缺失字段默认 `false`，三项互不耦合，例如 `send_input: false` 单独禁用 Ask AI 提问与 `/inputs` 提交而不影响 `edit_speakers: true`）；当 `viewer_role === "viewer"` 时强制三项权限均为 `false` 并进入只读模式，隐藏说话人改标、提问输入、异常标记、导出、邀请分享与释放入口，且仅允许访问本场 `snapshot`、`transcript` 与 `events`。

---

## 4. 验收标准

1. **CLI 零回归**：`sidear-io` 全部原有命令行参数、环境变量、单测（含 Windows MSVC `cargo check` / `cargo clippy`）与面试启动脚本行为 100% 保持不变。
2. **三端工程可编译**：`desktop/src-tauri` 在 Linux 下通过 `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test`，并交叉通过 Windows `x86_64-pc-windows-msvc` 的 `cargo check` 与 `cargo clippy`。
3. **共享前端与打包**。在 `web/` 运行 `npm run lint`、`npm run typecheck`、`npm test` 与 `npm run build`。运行 `tests/test_contracts.py` 检查桌面构建路径和各端版本。在 `desktop/` 通过 Tauri CLI 分别启动开发与打包流程，确认两者使用同一个前端。
4. **联调**。让原生桌面连接启用配对的 Docker 服务。用独立虚拟设备分别输入系统声和麦克风声，核对两个源都在采集、AEC3 启用、每次开始生成新会话、默认不保存诊断音频。停止后检查 `status=finished`，按轨核对质量统计和最终快照条数。手机分别用链接和手输码配对，刷新后能继续接收本场字幕，且只能读取获授权内容。
5. **验收边界**。离线模拟转写仅用于检查传输和收尾。真实回声、插话、长时转写和分人需要单独测量。Linux 可选播报的取消延时需要分别在空闲和采音中的设备上测量，空闲 PulseAudio 虚拟输出曾复现超过 50 ms 的取消延时。面试默认关闭播报。
