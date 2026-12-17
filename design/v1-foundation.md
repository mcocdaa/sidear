# Sidear v1 基础架构蓝图（第一性原理 · 自底向上）

> **文档归属（AI 派生蓝图）**：产品意图与用户拍板基准见[用户设计](user-design.md)；完整文档导航见[设计文档索引](README.md)。  
> **核心抽象**：Sidear 是一个**不侵入第三方软件、挂载在任意实时声音上的通用 Agent 行动流内核（app-agnostic real-time audio-to-action kernel）**。  
> 本文定义 v1 的正交积木、不可妥协不变量、已核实的平台硬约束与 L0→L3 依赖序；当前单路径核心契约见 [architecture.md](architecture.md)。

---

## 1. 7 块正交积木 × 8 个场景（零垂域内核）

内核绝不硬编码任何垂直场景，只提供 **7 块正交原语** 由用户或通用 Agent 自由组合：
- **B1 物理音频 I/O**：OS 级排己回环 `sys`、麦克风 `mic`、全局热键私有轨 `ptt`、压低原声与可打断播报（宿主机薄侧车 `sidear-io`）
- **B2 音频→语义**：`Silero VAD (32ms)` + 流式 WS ASR + 说话人分色；或特化原生 Audio-LLM
- **B3 内核通道与状态**：`EventBus`、`TrackRole(ambient|query)`、`user.input`、`context_docs`、`states`/`cards` 与会话相对时钟 `t_session`
- **B4 快轨认知**：1 个通用流式 `LLMProcessor`（按 Prompt + Gate + 三层有界记忆 + 输出目标组合）
- **B5 慢轨 Agent**：`McpBridge` + 常驻只读沙箱 `codex` / `agy`（水位推送唤醒 + 抢占插话）
- **B6 可打断语音输出**：流式 `TTSBackend` + 内存流式 `MediaStore` + `media.out` 最新覆盖抢占队列
- **B7 呈现与归档**：瘦 Web / CLI / 悬浮窗 Sink + 可选内核外 JSONL/Markdown 归档

| 场景 | B1 物理音频 I/O | B2 音频→语义 | B3 内核通道与状态 | B4 快轨 LLM | B5 慢轨 Agent | B6 语音输出 | B7 呈现/归档 |
|---|---|---|---|---|---|---|---|
| **1. 会议自动纪要 + 随时追问** | `sys`+`mic`+`ptt` | 流式 ASR + 分色 | `user.input` + 滚动状态 | 纪要 + 术语问答 | 可选 | 可选（PTT 回答） | Web + 导出 |
| **2. 挂听模式（AI 秘书/同传）** | `sys`(排己+压低原声)+`ptt` | 流式 ASR（或 Audio-LLM） | `user.input` | 压缩转播 / 同传 | — | **核心（最新覆盖）** | Web 字幕 |
| **3. 面试官实时画像与追问** | `sys`+`mic` | 流式 ASR + 分色 | `context_docs`(简历/JD) | 可选快追问 | **核心 (`codex`/`agy`)** | — | Web 卡片/状态 |
| **4. 游戏实时伴随** | `sys`(排己)+`ptt` | **原生 Audio-LLM**（听音效） | `user.input` | — / 极速快轨 | — | **核心（瞬时打断）** | Web / 悬浮层 |
| **5. 播客/网课精听导师** | `sys`+`ptt` | 流式 ASR | `context_docs`(讲义)+`user.input` | 术语卡 + 问答 | 可选深查 | 可选 | Web + 笔记 |
| **6. 销售/客服/谈判辅助** | `sys`+`mic` | 流式 ASR + 分色 | `context_docs`(话术库) | 异议/合规卡 | 可选 | — | Web + 导出 |
| **7. 无障碍字幕 + 声效提醒** | `sys`/`mic` | 流式 ASR + 声效识别 | 说话人管理 | 可选简化 | — | 可选 | CC 专注模式 |
| **8. 语音结对编程** | `ptt`/`mic` | 流式 ASR（松键零等） | `user.input` | — | **核心 (`codex`/`agy`)** | 简短确认 | CLI / Web |

---

## 2. 不可妥协的架构不变量

1. **物理防自激（排己回环 + 单一播报权）**：防止 `AI 播报 → 系统回环 → ASR` 无限死循环，必须同时成立两条物理约束——① OS 采集层排除 `sidear-io` 自身进程树（Windows `EXCLUDE_TARGET_PROCESS_TREE(self_pid)`、macOS `CATapDescription` 排己、Linux PipeWire 独立虚拟 Sink）；② **单一播报权（Single Playback Authority）**：开启系统回环采集时，**仅 `sidear-io` 进程树播放 `media.out`**，浏览器 Web UI 默认静音仅显示播报文本（用户显式开关才播），避免浏览器音频落入回环。
2. **隐私与信任边界（`TrackRole`: `ambient` vs `query`）**：`ambient`（`sys`/`mic`/`file`/`game`）为外部不可信世界音，正常进入 `transcript.*`、`SpeakerRegistry` 与可选 `--record`；`query`（私有 PTT 问 AI）默认**不落盘、不污染纪要与说话人**，松键发 `{"type":"eos"}` 后直接产出可信 `user.input(modality="voice")`，既容忍提问停顿又天然隔离信任域。
3. **可抢占流式语音与防积压（`MediaStore` + Latest-Wins）**：`AudioRingBuffer` 聚焦原始输入（默认 16 kHz mono PCM16LE，支持 per-track `sample_rate`）；每句播报只发 **1 条** `media.out` 控制事件（绝不把 20ms 音频帧塞入 `EventBus._log`），音频正文经独立纯内存流式 `MediaStore`（支持 24 kHz PCM/Opus，`GET /api/sessions/{id}/media/{media_id}` 本地与远端同协议）首包直出。通过 `action("play"|"stop")`、`channel`、`priority`（`reply/alert` 抢占 `secretary`）、`replace_key`（深度 1 最新覆盖）、`interrupt` 与硬 `ttl_sec`（过期即弃），从结构上消除挂听播报积压。
4. **级联主干 vs 特化 Audio-LLM**：**级联（`Silero VAD 32ms + Streaming WS ASR → Events → LLM/Agent → Streaming TTS`）必须做主干**——支撑 1–3 小时会议、原生说话人分色、可供 MCP 检索且成本约 `$0.15–$0.60/hr`（Soniox `~$0.12/hr`、豆包 SAUC `~¥1/hr`、本地 Sherpa-ONNX `$0`）。**原生 Realtime Audio-LLM**（Gemini Live 约 10 分钟连接/128k 上下文、OpenAI Realtime 15–30 分钟，成本高 5–10 倍）仅作特化 `Processor`，专攻 210–500ms 极低延迟与非人声/音效场景（如游戏伴随）。
5. **不可信语音三层隔离（只读沙箱 + 工具白名单）**：所有环境语音均视为不可信输入（防提示词注入写本地文件/窃密）——① OS 只读沙箱 + 工具白名单（只放行 `sidear` MCP 工具，拒绝一切文件/Shell/网络/全局外部 MCP）；② `McpBridge` 永不暴露写文件或命令执行工具；③ 文本边界明确区分 `<untrusted_transcript>` 与 `<trusted_user_query>`。
6. **最小认知原语**：快轨只建 **1 个**可组合 `LLMProcessor`（配合三层有界记忆：静态 `context_docs` 前缀缓存 + 滚动 `states["summary"]` + 近 3 分钟原文，无需向量库），慢轨只建 **1 个**事件驱动 `AgentProcessor`，不按场景复制垂域类。

---

## 3. 自底向上四层路线（严格依赖序 L0 → L1 → L2 → L3）

### L0：内核最小原语补完（已落地）
- **交互通道（8 → 9 事件）**：新增 `EventType.USER_INPUT = "user.input"`（统一文字与 PTT 提问）；`Card` 与 `MediaOut` 仅加可选 `reply_to`，不引入 `chat.*`/`assistant.reply`/`media.cancel` 等冗余事件。
- **轨道角色与日志卫生**：`TrackRole(ambient|query)` + `query` 轨豁免 `--record`；`AudioRingBuffer` 支持 per-track `sample_rate`；`TranscriptSegment` 补 `seq` 与会话相对时钟 `t_session`；`EventBus._log` 排除高频 `transcript.delta`（保留实时派发与 `snapshot()` 活跃段）；`GatePolicy.min_chars` 仅作用于 `transcript.*`；`ws_ingest` 支持 `?role=` 与长连接 JSON `{"type":"eos"}`。
- **流式 `MediaStore` 与动态组合**：新增内存流式 `MediaStore` + `media.out` 抢占字段 + `POST /media/stop`；`SidearRuntime` 保留 `Subscription` 句柄支持运行中 `attach_*`/`detach_*`/`list_plugins()`；`SessionManager` 接管多会话与 runtime 生命周期；HTTP 与 MCP 补齐读写对等（`POST /inputs`、`PUT/DELETE /context/{name}`、MCP `since_seq`/搜索/`get_inputs`/`update_speaker`/`emit_media`）；Web Sink 同步 `user.input` 与默认静音的可抢占 `media.out` 队列。

### L1：真实物理音频闭环（`sidear-io` 已落地，流式 ASR 按需升级）
- **统一跨平台 Rust 宿主机薄侧车 `sidear-io`（已落地，Linux + Windows）**：仅通过 Sidear 冻结 HTTP/WS 协议通信（与内核零耦合），单一二进制落地 4 块积木——排己系统回环 + 可选 `mic`（默认关闭防声学回环，默认 20ms 帧）/ 私有 `?role=query` PTT 轨（Windows `WH_KEYBOARD_LL` 全局热键默认 `F9`，Linux 终端 `Enter` 切换）/ 单一播报权 `<25ms` 硬打断 `media.out` 播放器 / Windows 崩溃自恢复 `ISimpleAudioVolume` 压低原声。Linux 侧通过 `libc::dlopen("libpulse-simple.so.0")` 零 `-dev` 头文件适配 PulseAudio / PipeWire-Pulse 与 WSLg，并在 `--sys` + `--play`（未指定自定义 `--sys-device`）下自动启用半双工防自激门控（播报期间 + 150ms 尾音丢弃回环帧）；Windows 侧基于 `wasapi` + `windows` 实现 `EXCLUDE_TARGET_PROCESS_TREE(self_pid)` 全双工进程排己回环与可选 `--include-pid`。
- **ASR 默认复用与可选低延迟升级**：默认直接复用现有 `DeepSeekASRProcessor`（零新增 Key 即可跑通完整真实音频闭环）；当场景需要 `<500ms` 实时同传字幕或单轨说话人分色时，再按需平滑挂接 `Silero VAD`（512 采样 = 32ms @ 16kHz）+ 流式 WS ASR（Soniox / 豆包 SAUC / 本地 Sherpa-ONNX 离线兜底）。
- **CI 与标签发布**：PR/Push CI 在 Linux 与 Windows 双平台运行 `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings` 与 `cargo test`；Python 侧运行 `ruff check .`、`ruff format --check src tests`、`ty check src` 与 `pytest`；Web 侧运行 `npm run lint`、`npm run typecheck`、`npm test` 与 `npm run build`；仅推送 `v*` 标签时触发 Release workflow 构建并发布 `sidear-io-linux-x86_64` 与 `sidear-io-windows-x86_64.exe`（附 `.sha256` 校验）。

### L2：双轨通用认知层 + 防积压流式 TTS（已落地）
- **快轨 `LLMProcessor` + 三层有界记忆（`context_window.py` / `llm.py`）**：单类零垂域子类、OpenAI 兼容流式客户端，内置三层记忆（排序 `context_docs` 前缀 + 滚动 `states["summary"]` + 近窗口 `<untrusted_transcript>` 与 `<trusted_user_query>` 隔离），提供 `notes`（`state.patch` 滚动纪要）、`qa`（流式 upsert `card.emit` + 可选语音提问 TTS）、`secretary`（`SKIP` 静默优先 + `ClauseSplitter` 句级直通 `MediaStore` + 深度 1 覆盖 + 硬 TTL + 即时 `media.out(action="stop")` 打断）3 个薄组合工厂。
- **慢轨只读沙箱 `AgentProcessor`（`agent.py`）**：托管后端采用 `CodexAppServerDriver`（`codex app-server --stdio` + 隔离临时 `CODEX_HOME`：只读沙箱、关闭内置 `apps`/`shell_tool`/`unified_exec`/`browser_use`/`computer_use`/`plugins` 并仅挂载 `sidear` MCP + 审批回调严格白名单，绝不修改 `~/.codex/`），环境变量密钥擦除（支持 `SIDEAR_AGENT_MODEL` 与 `SIDEAR_AGENT_ENV_ALLOWLIST`），两级水位 `cursor_seq` 推送唤醒（静默 0 token，`user.input` 立即抢占/插话）。其他外部 Agent（如 `agy`）不提供伪安全内置驱动，直接手动挂载 `/mcp` 或 `sidear mcp`。
- **流式 `TTSBackend`、可选归档、Web Audio PCM 与 CLI `--plugin` 组合**：`OpenAICompatTTSBackend`（OpenAI 兼容 `/audio/speech` PCM/WAV 流，支持 `SIDEAR_TTS_FORMAT` / `SIDEAR_TTS_SAMPLE_RATE`）+ `MockTTSBackend`（零 Key 离线兜底）+ `TTSProcessor`（将 `McpBridge.session_emit_media` 纯文本播报合成入 `MediaStore`）；Web UI 内置 `WebAudioPlayer` 流式解码 `audio/pcm` / `audio/l16`（默认静音）与一键 Export Markdown；可选 `JsonlArchiveSink` + 纯 `render_markdown` + `GET /api/sessions/{id}/export?format=md|json`；`sidear serve` 通过 opt-in 开关（`--llm`/`--tts`/`--agent codex`/`--agent-prompt`/`--archive`）与可重复 Python 组合钩子 `--plugin SPEC`（`path/to/file.py:setup` 或 `pkg.mod:setup`）组合，默认仍纯内存、零 LLM/Agent。

### L3：薄场景组合与特化模态（每场景 <50–100 行）
- 会议纪要+追问、挂听秘书/同传、面试官+MCP、播客导师、销售辅助均退化为 L0–L2 的薄预设/Prompt/Skill 组合。
- 游戏伴随等需听非人声或极低延迟场景，按需挂接特化 `AudioLLMProcessor`（Gemini Live / Qwen-Omni，可选 1fps 视觉帧），内核零改动。

---

## 4. 已核实的平台约束与开工前必测项

### 4.1 宿主机音频 I/O（已在本机 WSL2 + 官方文档核实）
- **WSLg PulseAudio 边界**：`unix:/mnt/wslg/PulseServer`（`RDPSink.monitor`）可供 Linux/WSL2 侧音频采集、播报与端到端冒烟，但仅为 RDP 音频桥，无法采集 Windows 宿主机其他桌面进程音频，也无进程排己、按应用混音与全局热键 → 采集 Windows 桌面应用仍须在 Windows 宿主机原生运行 `sidear-io`。
- **网络直通已就绪**：本机已启用 **WSL2 Mirrored Networking**，Windows 侧直连 `127.0.0.1:8765` 即达 WSL2 `sidear serve` 且绕开 VPN TUN（本机 `binfmt_misc` 未注册 `WSLInterop`，Windows 侧车需在 Windows 侧原生启动）。
- **WASAPI Process Loopback 硬陷阱（Win10 20348+ / Win11）**：`GetMixFormat()`/`GetBufferSize()`/`GetDevicePeriod()` 返回 `E_NOTIMPL`，必须显式传 `WAVEFORMATEX` + `AUDCLNT_STREAMFLAGS_AUTOCONVERTPCM`；静音时返回 0 包，不得阻塞时钟同步；`ISimpleAudioVolume` 修改会持久化进注册表，必须落盘快照并在退出/崩溃重启时恢复。
- **全局 PTT 热键**：`RegisterHotKey` 无松键事件，必须用 `WH_KEYBOARD_LL`（回调严格无锁 `<1ms`，按下 `<25ms` 硬停播报，松开即发 `eos`；高权限全屏游戏触发 UIPI 时提供 toggle-PTT 兜底）。
- **实现落地与跨 OS 陷阱**：统一 **Rust** 侧车（`sidear-io/`，无 GC 停顿）已落地 Linux（运行时 `dlopen("libpulse-simple.so.0")`，免 `-dev` 头文件）与 Windows（`wasapi` + `windows` 原生封装 `EXCLUDE_TARGET_PROCESS_TREE`）。后续跨 OS 路线需注意：macOS 14.2+ `CATapDescription` 需签名包声明 `NSAudioCaptureUsageDescription`（TCC 被拒时 API 仍返回 `noErr` 但吐全零 PCM）；Linux PipeWire 多应用精细路由可进一步结合独立虚拟 Sink 避免回环采集同一 Sink。

### 4.2 常驻只读 Agent 后端（已在本机实测 `codex 0.172.0` 与 `agy 1.5.25`）
- **`codex 0.172.0`（已实测并落地为托管后端 `--agent codex`）**：实测为进程构建隔离的临时 `CODEX_HOME`（复制 `0o600` `auth.json`，写入 `sandbox_mode = "read-only"`、`approval_policy = "on-request"`、`web_search = "disabled"`、`[features]` 关闭 `apps`/`shell_tool`/`unified_exec`/`browser_use`/`computer_use`/`plugins`/`remote_plugin`，仅配置 `[mcp_servers.sidear]` 与 9 工具白名单）并以 `codex app-server --stdio` 启动，可零修改 `~/.codex/` 且实测已加载 MCP 仅为 `['sidear']`（彻底阻断 `codex_apps` 与宿主机只读 Shell 泄漏）；支持 `thread/start`（静默 0 token）、`turn/start`、`turn/steer`、`turn/interrupt` 与服务端审批回调 fail-closed 拒绝一切非 `sidear` 请求。
- **`agy 1.5.25`（实测不满足托管只读沙箱要求，仅支持手动挂载 `/mcp`）**：实测 `agy acp --sandbox --stdio` 未声明 `mcpCapabilities`，且文档明确工作区 `hooks.json` 在超时/错误/崩溃时 **fail-open**，`stream-json` 亦不具备稳定可验证的托管安全隔离。因此 Sidear **不内置 `AgyStreamDriver`**；用户如需配合 `agy`，请直接由 `agy` 手动连接 `sidear serve` 暴露的 Streamable HTTP `/mcp` 或 `sidear mcp`（stdio）。

### 4.3 `[待实测 / Unverified]` 剩余宿主机验证项（`verify-the-constraint`）
> [!WARNING]
> 以下硬件/OS 行为仍依赖真机 Windows 11 环境验证：
> 1. **Win11 音频 2 分钟 Spike**：① 验证 `EXCLUDE_TARGET_PROCESS_TREE(self_pid)` 能否稳定采集腾讯会议（`wemeetapp.exe`）/ Zoom / Teams 的 `AudioCategory_Communications` 与蓝牙 HFP 音频（若静音可通过 `--sys-device` 回退到默认渲染端点）；② 验证调低目标应用 `ISimpleAudioVolume` 时 Process Loopback 是否保持满幅（OBS 报告为 pre-Volume-Mixer，本机 Win11 尚未实测；若衰减则设压低音量下限而非静音到 0%）。

---

## 5. 明确挡在内核之外的东西

- 第三方会议/游戏软件专属 hack、注入或屏幕抓取耦合
- OS 音频采集、音量混音/路由与全局热键（全部归宿主机侧车 `sidear-io`）
- 垂域状态机与重规则（面试 Rubric、游戏状态机、会议流程模板、YAML 工作流/DAG 引擎）
- 数据库、向量库、用户认证/多租户（默认纯内存，持久化由内核外 Sink 承担）
- 冗余事件类型（`chat.*`、`assistant.reply`、`media.cancel`、`user.command`）

> **头号避坑**：在 **L1 真实物理音频闭环（排己回环 + 全局 PTT + 低延迟流式 ASR）** 未于真实会议/视频中跑通前，**严禁**对着静态 WAV 回放堆砌垂域插件——延迟墙、VAD 误触、回环物理与 TTS 积压只在真实 OS 声音下暴露。
