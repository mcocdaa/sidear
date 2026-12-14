# Sidear 客户端架构与接口契约设计（`sidear-io` / `desktop` / `web`）

> **对齐上游**：衔接 [client-server.md](client-server.md)（`codex/client-server-design`）与 [v0.3-reliability-and-hardening.md](v0.3-reliability-and-hardening.md)。
> **职责边界**：客户端范围严格限定在 `sidear-io/`、`desktop/`、`web/`；Python 服务端、ASR、音色分人、异常录音诊断接口、Docker 与配对认证由服务端统一定义并经显式契约对接。保持现有 `sidear-io` CLI 参数与面试启动脚本 100% 兼容。

---

## 1. 架构分层（通用与具体分离）

```mermaid
flowchart TB
    subgraph web["web/（唯一共享 Preact 前端，零额外运行时依赖）"]
        UI["实时字幕 · 故障横幅 · 说话人改标 · 移动端窄屏适配"]
        CTRL["桌面控制条（仅 HostBridge.isDesktopHost 时显示）"]
        CLIENT["SidearClient（REST / WS / SSE + 可选 Bearer Token）"]
        BRIDGE["HostBridge 接口（Browser 无操作 / Tauri invoke+event）"]
    end

    subgraph desktop["desktop/（单一 Tauri v2 工程：Windows 优先，保留 Linux / macOS）"]
        TAURI["Tauri Host（托盘驻留 · 本地配置 · 命令与遥测桥接）"]
    end

    subgraph io["sidear-io/（Rust 采音核心库 sidear_io + 薄 CLI 入口）"]
        RT["CaptureRuntime（双轨采音 · AEC3 · 音量遥测 · WS 上传 · EOS 优雅收尾）"]
        BE["OS Backend（windows.rs / linux.rs / macos.rs 占位）"]
    end

    CLI["现有 sidear-io CLI（兼容全部脚本）"] --> RT
    TAURI --> RT
    BRIDGE <-->|"Tauri IPC"| TAURI
    RT -->|"PCM16LE WS + EOS + alert-io 卡"| SRV["Sidear Server"]
    CLIENT <-->|"HTTP / WS / SSE"| SRV
```

**三层解耦原则**：
1. **核心采音下沉为库（`sidear_io`）**：`sidear-io/src/lib.rs` 暴露与 UI/CLI 无关的采音引擎、设备枚举、双轨音量遥测与协议客户端；`sidear-io/src/main.rs` 退化为薄命令行外壳，确保 CLI 与桌面 App 行为完全同源。
2. **宿主机壳层极薄（`desktop/`）**：单一 Tauri v2 工程直接打包 `web/dist`，仅负责系统托盘、窗口关闭收进托盘、本地偏好持久化、`CaptureRuntime` 生命周期管理及退出时逐轨发送 `audio.eos`。
3. **单一共享前端（`web/`）**：桌面 App、桌面浏览器与手机浏览器运行同一份编译产物。通过 `HostBridge` 能力探测自动区分环境——手机与普通浏览器隐藏本机设备与采音控制，聚焦实时字幕、故障横幅与授权范围内的改标操作。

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
  - `CaptureRuntime::start(options)` 启动采音、AEC3、WS 上传、可选 `media.out` 播报、PTT 与故障卡上报，返回 `CaptureHandle`：
    - `telemetry_rx()` 以约 12 Hz 推送 `TelemetrySnapshot`（`running`、`server`、`session`、`aec_active` 及 `sys`/`mic` 两路的 `rms`/`peak`/`active`/`status`/`error`）；
    - `stop().await` 立即停止采音、等待在途音频冲刷并对活跃轨发送 `{"type":"eos"}`、安全归还音量 ducking 后退出。
- **协议与认证预留（`protocol.rs`）**：
  - `MediaClient` 与 `AudioUploader` / `EventSubscriber` 支持可选 `auth_token: Option<String>`（注入 `Authorization: Bearer <token>` 请求头），零侵入兼容当前无鉴权本地服务。
  - 严守契约：不在 `sidear-io/src/config.rs` 引入未在 `.env.example` 登记的 `SIDEAR_*` 环境变量。

### 2.2 `desktop/`：统一 Tauri v2 桌面工程

```text
desktop/
  src-tauri/
    Cargo.toml          # 依赖 sidear-io = { path = "../../sidear-io" } 与 tauri 2 (tray-icon)
    tauri.conf.json     # frontendDist = "../../web/dist", withGlobalTauri = true
    capabilities/default.json
    icons/              # 由 web/src/favicon.svg 生成的 PNG / ICO
    build.rs
    src/
      main.rs
      lib.rs            # Tauri 命令、托管状态、系统托盘与退出 EOS 钩子
      settings.rs       # OS 应用配置目录 JSON 持久化（零凭据入库）
```

- **系统托盘与后台采音**：
  - 点击窗口关闭按钮默认隐藏窗口至托盘，不中断进行中的采音会话；
  - 托盘菜单提供「显示/隐藏窗口」、「当前会话状态（空闲/采音中）」、「停止采音」、「退出（先停止采音并发送 `audio.eos` 再退出）」。
- **Tauri IPC 命令集**：
  - `get_host_info()` -> `{ platform, version, supports_capture }`
  - `list_audio_devices()` -> `Vec<AudioDevice>`
  - `load_client_config()` / `save_client_config(cfg)`（持久化服务器地址、默认轨开关、选定 `sys`/`mic` 设备、AEC/播报/PTT 选项；预留独立 token 字段，写文件权限收紧至用户本人可读）
  - `check_server(server_url, auth_token?)` -> 由 Rust 原生发起 `GET /api/health` + `GET /api/sessions`（绕过 WebView 预检差异，验证连通性与现有会话列表）
  - `start_capture(req)` / `stop_capture()` / `get_capture_status()`（防重入单会话托管；启动后以约 12 Hz 发出 `sidear://telemetry` 事件，状态变化发出 `sidear://status`）
  - `set_tray_status(label)`（供前端或内部状态同步托盘提示）

### 2.3 `web/`：桌面 App 与移动端共享 Preact 界面

保持 `web/package.json` 零新增第三方运行时依赖（通过 Tauri `withGlobalTauri` 访问 `window.__TAURI__`，浏览器环境零负担）：

- **`web/src/hostBridge.ts`**：统一定义 `HostBridge` 接口（`isDesktopHost`、`getHostInfo`、`listAudioDevices`、`loadConfig`、`saveConfig`、`checkServer`、`startCapture`、`stopCapture`、`getCaptureStatus`、`subscribeTelemetry`），浏览器模式返回干净的只读降级实现。
- **桌面控制抽屉 / 状态栏（`web/src/DesktopControls.tsx`，仅 `isDesktopHost` 渲染）**：
  - 连接配置：服务器地址、连通性测试、加入既有会话或「开始新会话 / 结束会话」单按钮切换（防重复点击）；
  - 双轨音量表：原生语义 `<meter>` / `role="meter"` + `tabular-nums` 实时显示 `sys` 与 `mic` 音量与每轨状态（健康 / 重连中 / 故障）；
  - 设备选择：`sys`（默认系统回环排己或指定输出设备）与 `mic`（默认或指定麦克风）下拉菜单 + 刷新按钮 + AEC3 开关。
- **移动端与窄屏响应式（`web/src/styles.css`、`index.html`、`main.tsx`）**：
  - 采用 `viewport-fit=cover`、`height: 100dvh`、安全区 `env(safe-area-inset-*)` 内边距与 `scroll-padding-bottom`；
  - `@media (pointer: coarse)` 下触控目标 `>= 44×44px`，桌面端保持紧凑 `>= 24×24px`；
  - 命名 CSS `@container` 查询与弹性换行工具栏，320px 宽屏下零水平溢出；窄屏优先展示实时字幕与顶部故障横幅，默认收起伴侣侧栏并支持一键滑出。
- **动态切换连接目标与异常标记槽位（`web/src/client.ts`）**：
  - `SidearClient` 支持运行期重连至新 `apiBase` / `sessionId` / 可选 `authToken`（桌面连接远端服务器或切换新旧会话时无需刷新页面）；
  - 定义显式 `ServerCapabilities` 与 `flagSegmentAnomaly(segId, note?)` 接口槽位：**仅当服务端宣告支持诊断标记能力时在字幕行展示手动异常标记按钮**，在后端接口未就绪前绝不发出假请求或暴露必然 404 的死按钮。

---

## 3. 待与后端（Codex）对齐的 4 项接口契约

客户端第一版已完全基于当前真实 Sidear API 可运行；以下 4 项后端新增能力由 Codex 统一定义，待确认后客户端做薄适配即可无缝接入（零架构返工）：

1. **Tauri WebView Origin / CORS 与鉴权格式**：
   - Tauri v2 打包加载本地 `web/dist` 时，Windows WebView2 的 Origin 为 `http://tauri.localhost`（Linux/macOS 为 `tauri://localhost`）。需确认服务端 `DEFAULT_CORS_ORIGINS` 与 WS Origin 校验是否放行上述 Origin。
   - 认证方式：REST 使用 `Authorization: Bearer <token>`；由于浏览器原生 `WebSocket` / `EventSource` 无法自定义 HTTP 请求头，需确认远程 WS/SSE 鉴权采用 query 参数、cookie 还是 subprotocol，以及一次性配对码换取 token 的接口路径。
2. **会话启动与结束语义**：
   - 当前 `POST /api/sessions` 仅创建空 `SessionContext`，`DELETE /api/sessions/{id}` 直接关闭。需确认新版「开始会话」是否复用 `POST /api/sessions`（请求体含 `asr_mode`、`archive`、`diagnostics` 等，返回 `{session_id, asr_mode, capabilities}`），以及「结束会话」是否新增 `POST /api/sessions/{id}/stop`（保留可导出状态）而非直接删除。
3. **手动标记异常接口（质量诊断）**：
   - 需确认点击字幕旁「标记异常」按钮时的请求路径、字段（如 `POST /api/sessions/{id}/diagnostics/mark`，`{seg_id, reason?, note?}`）及 `/api/health` 或 `/snapshot` 中宣告诊断模式开启的字段名（如 `capabilities.diagnostics: boolean`）。
4. **共享链接只读权限信号**：
   - 手机扫码以只读身份打开网页时，需确认 `/snapshot` 返回的权限/角色字段（如 `permissions: { edit_speakers, flag_anomaly, send_input }` 或 `viewer_role: "viewer" | "host"`），以便前端隐藏无权限的编辑入口。

---

## 4. 验收标准

1. **CLI 零回归**：`sidear-io` 全部原有命令行参数、环境变量、单测（含 Windows MSVC `cargo check` / `cargo clippy`）与面试启动脚本行为 100% 保持不变。
2. **三端工程可编译**：`desktop/src-tauri` 在 Linux 下通过 `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test`，并交叉通过 Windows `x86_64-pc-windows-msvc` 的 `cargo check` 与 `cargo clippy`。
3. **共享前端与契约全绿**：`web/` 通过 `npm run lint`（严格零 emoji / 合规 SVG）、`npm run typecheck`、`npm test`（连续两轮）与 `npm run build`；Python `tests/test_contracts.py` 与 `git merge-tree` 对 `codex/asr-stability` 保持零冲突。
