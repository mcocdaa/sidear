<div align="center">

# Sidear

**耳朵的 Sidecar —— 实时多模态音频-语义流内核。**

[![CI](https://github.com/mcocdaa/sidear/actions/workflows/ci.yml/badge.svg)](https://github.com/mcocdaa/sidear/actions/workflows/ci.yml)
[![Python 3.12+](https://img.shields.io/badge/Python-3.12%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![sidear-io](https://img.shields.io/badge/sidear--io-Rust%20Linux%20%2B%20Windows-DEA584?style=flat-square&logo=rust&logoColor=white)](sidear-io/)
[![Web Sink](https://img.shields.io/badge/Web%20Sink-Preact%20%2B%20TS%20%2B%20Vite-673AB8?style=flat-square&logo=preact&logoColor=white)](web/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue?style=flat-square)](LICENSE)

[**English**](README.md) · [**简体中文**](README_CN.md)

</div>

---

Sidear 是一个本地优先、可平滑切换远端 C/S 模式的 Python **实时音频-语义流内核**与轻量 Preact Web Sink，用于将实时采集或回放音频转化为低延迟无障碍字幕、伴侣状态卡片、Agent 实时上下文与独立解说音轨。核心铁律：**内核零双路径、零伪继承**。

## 架构：单路径内核 + 外部传输层

Sidear 清晰划分为三层：**Core 流内核**（`AudioRingBuffer` + `MediaStore` + `EventBus` + `SessionContext` / `SpeakerRegistry` / `SessionManager` + `SidearRuntime`）、**外部传输层**（`server.py` HTTP/SSE/WS 与 `mcp_bridge.py` Live MCP，基于 `SessionManager`），以及 **3 个纯插件基类**（`Source` / `Processor` / `Sink`）。

```mermaid
flowchart LR
    SRC["Source 插件群 (WAV 回放 / WS 音频 / sidear-io)"] -->|"PCM16LE + role + audio.eos"| CORE

    subgraph CORE["Sidear Core 单路径内核 (Python)"]
        BUF["AudioRingBuffer & MediaStore (默认纯内存, audio_ref / media_id)"]
        BUS["EventBus (7 组 / 9 规范事件 + 统一 GatePolicy)"]
        STATE["SessionContext / SessionManager (说话人 + 持久状态 + 卡片 + 提问)"]
    end

    CORE <-->|"显式订阅 + Gate + 回写"| PROC["Processor 插件群 (ASR / LLM / Agent / TTS / Audio-LLM)"]
    CORE -->|"进程内只读订阅"| SINK["Sink 插件群 (CLI 字幕 / 音频解说 / 归档)"]
    CORE <-->|"SessionManager 读写 / 只读推流"| TRANS["外部传输层 (server.py HTTP/SSE/WS & McpBridge Live MCP)"]
    TRANS -->|"WS / SSE (不含 audio.chunk)"| WEB["Web Sink (Preact + TS 共享前端)"]
    TRANS <-->|"stdio / Streamable HTTP /mcp"| MCP["外部 MCP 客户端 (agy / codex)"]
```

### 核心设计铁律

- **诚实分层、内核零双路径**：由 Core、外部传输层（`server.py` 与 `src/sidear/mcp_bridge.py` 中的 `McpBridge`，不做伪 `Processor` 继承）及 3 个对称插件基类（`Source.run(ctx)`、`Processor.on_event(ctx, event)`、`Sink.on_event(ctx, event)`）组成，流转 7 组 / 9 个规范事件（`audio.chunk` / `audio.eos`、`transcript.delta` / `transcript.final`、`speaker.updated`、`state.patch`、`card.emit`、`media.out`、`user.input`）。
- **音频边界、`TrackRole` 与 `audio.eos` 干净冲刷**：输入 PCM16LE（默认 16 kHz 单声道，支持 per-track `sample_rate`）留在 `AudioRingBuffer` 中以 `audio_ref` 寻址，输出播报走纯内存流式 `MediaStore`。高频 `audio.chunk` 与 `transcript.delta` 均不进入语义历史 `_log`（仍实时派发；`audio.chunk` 默认不推 UI，活跃未定稿段留在 `snapshot()`）。`TrackRole`（`ambient` | `query`）隔离私有 PTT 提问：`query` 轨默认不落盘、不污染转录与说话人，收到 `audio.eos`（含持久 WS 的 JSON `{"type":"eos"}`）直接产出 `user.input(modality="voice")`。
- **可抢占 `media.out` 与单一播报权**：每句播报只发 1 条 `media.out` 控制事件（`action="play"|"stop"`、`channel`、`priority`、`replace_key`、`interrupt`、`ttl_sec`、`reply_to`），从结构上消除 TTS 积压；Web UI 音频播报默认**关闭（静音）**，避免与宿主机回环侧车形成声音自激。
- **显式通配与统一门控（`GatePolicy`）**：`subscribes = ()` 默认不匹配任何事件，通配须显式声明 `("*",)`。所有 `Processor` 共享内置 `cooldown_ms`、`min_chars`（严格仅作用于 `transcript.*`）、`predicate` 与 `single_flight` 单飞合并，防止慢速 LLM/Agent 积压队列。
- **纯本地 = C/S 特例、严格会话查表与运行期组合**：默认连接 `127.0.0.1:8765`，替换远端地址即切换 C/S 模式；未知 `session_id` 严格返回 HTTP `404` / WS `4404`（`McpBridge` 抛 `ValueError`）；`SessionManager` 托管 `SidearRuntime` 生命周期，且 `SidearRuntime` 支持运行中 `attach_*` / `detach_*` 动态组合。
- **多轨说话人默认隔离 + 回溯合并/解并与单句改标**：`ambient` 轨道说话人默认加轨道前缀（`mic:spk_1`、`sys:spk_1`、`file:spk_1`）并统一 8 色调色板，随时通过 `speaker.updated` 改名、跨轨合并、解并（`merge_into: ""`）或按 `seg_id` 单句改标，在 Web UI、CLI 与 MCP 间实时热同步。
- **统一故障告警与自动消警（不新增 `EventType`）**：采集端断流（`sidear-io`）、通用只读 ASR 健康监控（`health.py`）与 `XfyunASRProcessor` 故障/重连提醒均复用 `card.emit` 确定性 `card_id`，恢复后以 `ttl_sec=0` 自动消警，并在 Web 顶部始终以高对比度横幅展示（即使处于 CC 专注模式也可见）。

用户拍板的产品与界面基准见 [design/user-design.md](design/user-design.md)，完整设计导航与目录说明见 [design/README.md](design/README.md)；单路径内核契约见 [design/architecture.md](design/architecture.md)，服务端扩展边界见 [design/server-boundaries.md](design/server-boundaries.md)，多端接口与客户端架构见 [design/app-api.md](design/app-api.md) 与 [design/desktop-client.md](design/desktop-client.md)。

---

## 同一条总线支撑的典型场景

- **无障碍实时 CC 字幕**：高对比度、低延迟、支持 `aria-live` 的实时字幕流与无干扰 **CC 专注模式**，点击说话人标签即可行内改名、合并或解并。
- **面试官副驾驶（`agy` / `codex` Live MCP）**：通过 `McpBridge`（`stdio` 或 Streamable HTTP `/mcp`）连接处于**只读沙箱**中的 `agy` / `codex`，读取实时字幕与上下文文档，通过 `state.patch` 更新候选人画像与 Rubric，并通过 `card.emit` 推送追问建议。
- **实时术语解释卡片**：挂载轻量 BYO 快速 LLM `Processor`，经 `GatePolicy` 节流后在字幕旁弹出简明术语与背景卡片。
- **“足球解说”独立 TTS 播报模式**：由解说 `LLMProcessor` + `TTSProcessor` 产出 `media.out` 事件，通过 `AudioOutSink` 在独立音轨播放实时解说。
- **原生 Audio-LLM 无缝演进**：由于 `audio.chunk` 直接携带 `AudioRingBuffer` 的 `audio_ref` 指针，未来的 `AudioLLMProcessor` 可直接订阅原始音频并输出卡片或语音，内核无需维护两套路径。

---

## 当前已实现范围（v0 + L0 + L1 音频 I/O + L2）vs. 路线图（L1 ASR 升级与 L3）

Sidear 严格自底向上推进：**v0 + L0 + L1 音频 I/O + L2** 已夯实单路径内核、`user.input`、`TrackRole` 隐私边界、流式 `MediaStore`、HTTP/MCP 对等契约、统一 Rust 跨平台音频侧车 `sidear-io`（Linux + Windows），以及按需启用的双轨通用认知与 TTS 层（`LLMProcessor`、流式 `TTSBackend`/`TTSProcessor`、只读沙箱 `AgentProcessor`、`JsonlArchiveSink` + `/export`），后续按需叠加低延迟流式 ASR 与薄 L3 场景预设/Audio-LLM 插件。

| 层级 | 当前已实现（v0 + L0 + L1 音频 I/O + L2） | 后续路线图（L1 ASR 升级与 L3，内核零分叉） |
|---|---|---|
| **Core 内核** | `AudioRingBuffer`（默认纯内存、per-track `TrackRole` 与 `sample_rate`、`query` 豁免 WAV）、纯内存流式 `MediaStore`、`EventBus`（9 规范事件、`_log` 排除 `audio.chunk`/`transcript.delta`、显式 `("*",)` 通配、有界 UI 流、原子 `seq`）+ `GatePolicy`、`SessionContext`（`inputs`、`t_session`、`Card.reply_to`、`MediaOut`）+ `SpeakerRegistry` + `SessionManager`（托管 runtime）、可热插拔 `SidearRuntime` | 内核外薄预设组合加载器 |
| **外部传输层** | `server.py`（FastAPI HTTP/SSE/WS：会话 CRUD、`/transcript`、`/segments/{seg_id}/speaker`、`/inputs`、`/state/{ns}`、`/context/{name}`、流式 `/media/{id}`、`/media/stop`、`/export?format=md\|json`、带单写者保护的持久 `?role=` WS；未知会话严格 `404`/`4404`）、`McpBridge`（`src/sidear/mcp_bridge.py`，基于 `stdio` 或 `/mcp` 提供 9 个实时会话工具，含 `session_update_speaker(seg_id=...)`） | 外部鉴权代理 |
| **Source 与音频 I/O** | `FileReplaySource`（后台线程解码 WAV + `audio.eos`）、持久 WebSocket 二进制 PCM16LE 推流（`/ws/sessions/{id}/audio/{track}?role=ambient\|query` + JSON `{"type":"eos"}` + 单写者保护）、统一 Rust 宿主机侧车 **`sidear-io/`**（`--sys`+`--mic` 双轨自动启用纯 Rust `sonora` WebRTC AEC3 含 `has_clock_drift`；Windows WASAPI 排己回环 + 6 种可恢复错误重开 + 默认设备热切换监听 + 尽力启用 `StreamOption::Raw`；Linux PulseAudio/PipeWire-Pulse 运行时 `dlopen` 含断流重开循环与半双工防自激门控；WS 建连/发送超时 + Ping 优先保活 + `alert-io-<track>` 故障上报与自动消警；`WH_KEYBOARD_LL` / 终端 PTT 默认 `F9`（Win）/ `Enter`（Linux）；`<25ms` 可打断 `media.out` 播报；Windows 崩溃自恢复压低原声） | `sidear-io` macOS `CATapDescription` 后端 |
| **Processor 处理器** | **ASR**：`QwenASRProcessor`（千问流式转写与本地分人）、`DeepSeekASRProcessor`（BYO DeepSeek ASR API、按轨流水线 RMS VAD 与起音 `t_session` 锚定）+ `LocalSpeakerTurns`（`--asr deepseek-diarized`，面试主力本地 ONNX 分段与音色分人）、`XfyunASRProcessor`（讯飞实时语音转写大模型流式 WebSocket、`<500ms` 延迟、`role_type=2` 词级分人、发送/活性超时、指数退避、`XFYUN_VAD_RMS`、空闲止损、自带故障与重连提醒、`TrackRole.QUERY` 隔离）、`MockASRProcessor` · **健康监控**：只读 `watch_asr_health`（`health.py`）发射/自动消警 `alert-asr-<proc_id>` · **L2 快轨与 TTS**：`LLMProcessor` + 三层有界记忆 `context_window` + `notes`/`qa`/`secretary` 预设、`OpenAICompatTTSBackend` / `MockTTSBackend` / `ClauseSplitter` / `TTSProcessor` · **L2 慢轨 Agent**：只读沙箱 `AgentProcessor`（`CodexAppServerDriver`，隔离临时 `CODEX_HOME`、环境变量脱敏与水位推送唤醒；`agy` 等外部客户端手动接入 `/mcp` 或 `sidear mcp`） | 其他流式 ASR 后端（Soniox / 豆包 SAUC / 本地 Sherpa-ONNX）；可选本地 `sherpa-onnx` TTS；L3：薄场景预设与特化 `AudioLLMProcessor` |
| **Sink 与共享前端** | `CliSubtitleSink`（终端 ANSI 实时字幕）、可选 `JsonlArchiveSink` + `render_markdown`（`GET /api/sessions/{id}/export?format=md\|json`）、`sidear-io` 单一播报权 `<25ms` 可打断播放器、Tauri v2 桌面端（`desktop/`），以及桌面与手机共用的 **Preact + TypeScript + Vite 前端**（`web/`：按 `(t_session, seq)` 排序的实时 CC 字幕、CC 专注模式、全模式始终可见的顶部故障告警条、实时音量液面 SVG、单一设置抽屉、说话人改名/合并/解并与单句改标热同步、对话流式 AI 侧栏、默认静音的流式 Web Audio 播报与一键导出 Markdown） | 下游系统同步集成（如 [MeetFlow](https://github.com/mcocdaa/MeetFlow)） |

---

## 快速开始（BYO API）

### 环境要求

- **Python 3.12+** 与 [`uv`](https://docs.astral.sh/uv/)
- **Node.js 22+**（仅构建或开发 `web/` 前端时需要）
- **Rust（stable）**（可选——仅从源码编译 `sidear-io` 时需要；推送 `v*` 标签后会在 GitHub Releases 发布 Linux 与 Windows `.exe` 预编译产物）
- 默认转写需要 `DEEPSEEK_API_KEY` 和下方的两个分人模型。离线测试与 `--asr mock` 无需密钥。

### 1. 安装与配置

```bash
git clone https://github.com/mcocdaa/sidear.git
cd sidear

uv sync --frozen
cp .env.example .env
# 编辑 .env 填入 DEEPSEEK_API_KEY=...（切勿提交 .env）
```

构建轻量 Preact Web Sink 静态资源（由 FastAPI 在 `/` 直接托管）：

```bash
cd web && npm install && npm run build && cd ..
```

### 2. 启动、回放与 MCP 桥接

在终端运行 `sidear help` 查看命令，`sidear help serve` 查看转写模式和启动示例。采集端支持 `--help`。服务启动后，可在浏览器或桌面端顶栏打开 **Settings** 查看当前会话的转写模式、音频设备、配对状态与预检信息。

`serve`、`replay` 和带回放的 `mcp` 默认使用 `deepseek-diarized`。启动前按下方说明放好分人模型。密钥或模型缺失时启动失败。只做离线演示请显式指定 `--asr mock`。旧脚本需删除 `--asr auto` 或改为指定供应商。

`--llm secretary` 需显式选择 `--tts openai` 或 `--tts mock`。用 `--agent-prompt @文件路径` 读取文件，普通字符串作为正文。Python 集成见[装配与迁移](design/server-boundaries.md)。

> 提示：本地运行建议加上 `uv run --frozen ...`，可直接使用锁定的依赖环境而不改写 `uv.lock`。

```bash
# 1. 启动唯一的 HTTP / SSE / WS + Web Sink + Streamable HTTP /mcp 服务（默认 http://127.0.0.1:8765）
#    默认纯内存且不挂载任何 LLM / Agent
uv run --frozen --extra speakers sidear serve

#    或按需启用 L2 快轨认知、流式 TTS、隔离沙箱 Codex Agent、JSONL 归档与 Python --plugin 组合钩子
uv run --frozen --extra speakers sidear serve --llm notes,qa --tts mock --archive ./archive
uv run --frozen --extra speakers sidear serve --llm secretary --tts openai --agent codex --agent-prompt @./prompt.txt
uv run --frozen --extra speakers sidear serve --plugin ./my_plugin.py:setup

#    或在同一服务中回放本地 WAV 并通过 Web UI + /mcp 实时查看（加 --asr mock --fast 可离线演示）
uv run --frozen --extra speakers sidear serve --replay path/to/audio.wav

# 2. 纯本地 CLI 回放（FileReplaySource -> Core -> ASR -> CliSubtitleSink，不启动 HTTP 服务）
uv run --frozen sidear replay path/to/audio.wav --asr mock --fast

# 3. 纯 stdio Live MCP 服务（供 agy / codex 接入；Streamable HTTP /mcp 请使用 sidear serve）
uv run --frozen sidear mcp

# 4. 直连运行中 `sidear serve` 的极速薄 HTTP/SSE 客户端 CLI（零 MCP 配置，任意 Agent 单会话按需调用）
sidear read                                # 增量读转写（首行输出 next="--since-seq N"）
sidear wait --since-seq 42 --idle-ms 2000  # 挂 SSE 阻塞等待新定稿句段与停顿（替代定时轮询）
sidear read --what md --no-cards           # 纯净 Markdown 对话稿导出（不含伴侣卡片）
sidear speaker sys:spk_1 --name 候选人     # 回溯改名（加 --seg ID 可单段修正说话人）
sidear card "追问建议" "深挖 FSDP 通信重叠" # 向 Web UI 发卡片（body 传 '-' 从 stdin 读）
```

**面试主力方案（`deepseek-diarized` 本地音色分人）**。默认使用 `deepseek-diarized`。切换到讯飞请指定 `--asr xfyun`（可通过 `XFYUN_VAD_RMS` 调节语音检测阈值，默认 `220`）。双轨面试在服务端执行 `uv run --frozen --extra speakers sidear serve --asr deepseek-diarized`，音频宿主机配合 `sidear-io --sys --mic --no-play --no-ptt`。各轨分别按说话人切原音，字幕定稿沿用同轨已识别音色编号；临时字幕的音色待定，同时发声片段可能标为重叠或未知。需配置 `DEEPSEEK_API_KEY`，并在 `~/.local/share/sidear/models`（可用 `SIDEAR_SPEAKER_MODELS` 覆盖）放置 [Pyannote 分段模型](https://huggingface.co/csukuangfj/sherpa-onnx-pyannote-segmentation-3-0/resolve/main/model.onnx)（`segmentation.onnx`）与 [3D-Speaker 中文声纹模型](https://github.com/k2-fsa/sherpa-onnx/releases/download/speaker-recongition-models/3dspeaker_speech_eres2net_base_sv_zh-cn_3dspeaker_16k.onnx)（`embedding.onnx`）。

**千问实时字幕与本地分人**。在服务端设置 `DASHSCOPE_API_KEY`，安装与 DeepSeek 分人模式相同的两个模型。每轨音频（含静音）实时发到[千问 3.1 ASR Flash Streaming](https://platform.qianwenai.com/docs/models/qwen-audio-3-1-asr-flash-streaming)。服务端在定稿时按会话、按轨匹配本地声纹，短应答可能标为未知。回放 WAV 时建议用正常速度。

```bash
# 可选。每次任务都会将这些热词发给千问，请勿填写个人信息。
export QWEN_ASR_HOTWORDS='loss,鞍点,求偏导,Schwartz 空间,KV Cache,LoRA'
uv run --frozen --extra speakers sidear serve --asr qwen
```

采音前确认 `asr_mode=qwen`。单独指定的 `--glossary` 只用于本地提示。断线时最多重传最近 20 秒未定稿的音频，重传可能额外计费。缺口可通过告警和会话质量查看。私有语音提问有缺口时整条丢弃。

| 命令 | 职责 | 选项 |
|---|---|---|
| `sidear serve` | 唯一 HTTP/WS/SSE/Web Sink + Streamable HTTP `/mcp` 服务（支持按需 L2 插件、`--plugin` 钩子与实时回放） | `[--host 127.0.0.1] [--port 8765] [--session default] [--asr qwen\|xfyun\|deepseek\|deepseek-diarized\|mock\|none] [--glossary FILE] [--access-token-file FILE] [--diagnostics-dir DIR] [--replay WAV] [--fast] [--hold/--no-hold] [--track file] [--chunk-ms 500] [--record DIR] [--archive DIR] [--llm notes\|qa\|secretary] [--tts none\|openai\|mock] [--agent codex] [--agent-prompt TEXT_OR_FILE] [--plugin SPEC] [--no-mcp] [--no-cli-sink] [--no-deltas] [--context KEY=PATH]` |
| `sidear replay <wav>` | 纯本地 CLI 回放（不启动 HTTP 服务） | `[--asr qwen\|xfyun\|deepseek\|deepseek-diarized\|mock] [--fast\|--realtime] [--track file] [--chunk-ms 500] [--record DIR] [--session default] [--no-deltas] [--context KEY=PATH]` |
| `sidear mcp` | 纯 `stdio` Live MCP 服务（供 `agy` / `codex` 接入） | `[--session default] [--replay WAV] [--asr qwen\|xfyun\|deepseek\|deepseek-diarized\|mock] [--fast] [--context KEY=PATH]` |
| `sidear read` | 薄 HTTP 客户端：增量读转写（`--since-seq`，每行含 `seg=<seg_id>`）、Markdown（`--no-cards`）、说话人、状态、提问或会话列表 | `[--what transcript\|md\|speakers\|state\|inputs\|sessions\|quality] [--recent-sec N] [--since-seq N] [--limit 50] [--speaker ID] [--query TEXT] [--include-deltas] [--no-cards] [--json] [--server URL] [--session ID]` |
| `sidear wait` | 订阅实时 SSE 阻塞等待新定稿句段并按停顿防抖返回（每行含 `seg=<seg_id>`，替代轮询） | `[--since-seq N] [--min-segments 1] [--idle-ms 2000] [--timeout 120] [--limit 500] [--speaker ID] [--query TEXT] [--json] [--server URL] [--session ID]` |
| `sidear card <title> <body>` | 向运行中的服务发/更新伴侣卡片（`-` 从 stdin 读） | `[--kind insight] [--id CARD_ID] [--plugin cli] [--ttl SEC] [--reply-to ID] [--json] [--server URL] [--session ID]` |
| `sidear speaker <id>` | 重命名、设置角色/颜色、合并/解并说话人，或单段改标（`--seg`） | `[--name NAME] [--role ROLE] [--color HEX] [--merge-into ID] [--seg SEG_ID] [--json] [--server URL] [--session ID]` |
| `sidear pair ACTION [ID]` | 生成桌面或只读手机配对码、列出设备、撤销授权 | `desktop\|viewer SESSION_ID\|list\|revoke DEVICE_ID`，附加 `--token-file FILE [--server URL] [--json]` |
| `sidear help [COMMAND]` | 查看命令总览或指定子命令帮助与启动示例 | `[serve\|replay\|mcp\|read\|wait\|card\|speaker\|pair\|help]` |

**桌面端与手机端**

在[桌面应用](desktop/README.md)里选好服务地址和音频设备。点 **Start** 新建本场，点 **Share** 邀请手机只读观看，点 **Stop** 等待双轨关闭并取回末句。关窗口后仍会在托盘继续采音。Windows 和 Linux 支持原生采音，macOS 当前只能看字幕。

用 `sidear help pair` 查看如何生成桌面或手机一次性配对码、列出已配对设备和撤销授权。

桌面端和手机端共用[会话接口](design/app-api.md)。服务端可使用 `--access-token-file FILE` 开启配对，用 `--diagnostics-dir DIR` 允许新建会话逐场开启异常片段保存。两项默认关闭。参见 [Docker 部署与隐私设置](deploy/README.md)。

**本场术语提示（可选）**

```bash
uv run --frozen --extra speakers sidear serve --asr deepseek-diarized --glossary examples/math-glossary.json
```

`serve`、`replay` 和 `mcp` 都支持 `--glossary FILE` 或环境变量 `SIDEAR_GLOSSARY`。留空即关闭。复制[示例词表](examples/math-glossary.json)，填写标准词 `term` 和常见误听 `aliases`。可用 `context` 要求本句或同轨前 30 秒内的定稿至少出现一个提示词。例如“梯度”和“暗点”一起出现时提示“鞍点”，单说“屏幕有暗点”不提示。

词表只在本地匹配定稿。候选词会显示在带轨道和时间的卡片里，原始字幕保持不变。导出和归档可包含命中的卡片。`sidear read --what md --no-cards` 可只看原文。两轨独立分人，新人第一次简短回应可能暂标为未知，后续发言确认后才使用新编号。

会中可用 MCP `session_patch_state` 给当前会话的 `glossary` 命名空间传入 `data={"军方误差":"均方误差"}`，后续匹配时优先提示。清空用 `op="replace"` 和 `data={}`。改词会进入会话状态和已启用的归档，避免填写个人信息。关闭词表后不会产生提示。

**预检、增量字幕与会后质量**

桌面设置中点 **Preflight**，检查连接、当前转写模式、所选设备和回声消除配置。此操作不开麦，也无法验证云端授权和真实声音。开始后分别确认两轨音量及收音、临时字幕和定稿的更新时间。千问显式开启时会显示未发音频秒数和待定稿数。点击未判定或重叠的句子可单独改人。

```bash
sidear read --session SESSION_ID --recent-sec 120 --include-deltas --limit 500 --json
sidear read --session SESSION_ID --what quality
```

继续读取时追加 `--since-seq N`，N 取上次的 `last_seq`。按 `seg_id` 更新临时字幕。MCP 对应 `session_get_transcript(recent_sec=120, final_only=false, limit=500)`。结束后、释放前再读一次质量报告。定稿间隔、未判定比例和疑似回声计数都不能直接当作错误率。详见[接口约定](design/app-api.md)。

若需要前端热更新开发（`http://localhost:5173`，自动将 `/api` 和 `/ws` 代理至 `127.0.0.1:8765`）：

```bash
cd web && npm run dev
```

### 3. 原生音频侧车（`sidear-io`）

`sidear-io`（`sidear-io/`）是面向 **Linux / WSL2**（运行时 `dlopen("libpulse-simple.so.0")` 适配 PulseAudio / PipeWire-Pulse / WSLg，免 `-dev` 头文件，且在 `--sys` + `--play` 共用默认 Sink 时自动启用半双工防自激门控）与 **Windows**（原生 WASAPI 排己回环、`WH_KEYBOARD_LL` 全局 PTT 与崩溃自恢复 `ISimpleAudioVolume` 压低原声）的单一二进制 Rust 侧车，仅通过 Sidear 冻结 HTTP/WS 协议通信。

- **预编译产物与桌面安装包**：推送 `v*` 标签时由 [`.github/workflows/release.yml`](.github/workflows/release.yml) 统一执行版本一致性与发布前检查、Linux Docker 镜像构建冒烟，并将 `sidear-io-linux-x86_64`、`sidear-io-windows-x86_64.exe` 及 Windows x64 桌面 NSIS 安装包（均附 `.sha256` 校验）发布至 [GitHub Releases](https://github.com/mcocdaa/sidear/releases)。普通分支提交的 [`.github/workflows/ci.yml`](.github/workflows/ci.yml) 仅做代码与静态配置检查，不构建镜像或安装包。从 v0.3.1-rc.1 起，Linux x86_64 产物在 Ubuntu 24.04（glibc 2.39）上构建并验证启动。
- **源码编译**：`cd sidear-io && cargo build --release`（输出 `sidear-io/target/release/sidear-io[.exe]`）。

**Linux / WSL2：**

```bash
# 1. 启动 Sidear 服务（默认 http://127.0.0.1:8765）
uv run --frozen --extra speakers sidear serve

# 2. 启动 sidear-io（系统回环 + Enter 切换 PTT + 单一播报权）
./sidear-io/target/release/sidear-io --server http://127.0.0.1:8765 --session default

# 可选：指定 PulseAudio/PipeWire monitor，或佩戴耳机时开启环境麦
./sidear-io/target/release/sidear-io --sys-device RDPSink.monitor --mic --chunk-ms 20
```

**Windows（原生宿主机——开启 WSL2 Mirrored Networking 时可直接连接 `127.0.0.1:8765` 的 WSL2 `sidear serve`）：**

```powershell
# 默认：排己 WASAPI 回环 + F9 全局 PTT + <25ms 硬打断播报
.\sidear-io-windows-x86_64.exe --server http://127.0.0.1:8765 --session default

# 可选：仅采集指定进程树、压低其他应用音量至 15%，并改用 F8 触发 PTT
.\sidear-io-windows-x86_64.exe --include-pid 12345 --duck 0.15 --ptt-key F8
```

外放双轨面试场景推荐使用 `sidear-io --sys --mic --no-play --no-ptt` 对接 `sidear serve --asr deepseek-diarized`。**Windows** 侧 WASAPI 支持 6 种可恢复采集错误指数退避重开、默认播放/录音设备热切换监听（`<=50ms` 重建客户端）、启用 AEC3 时尽力请求 `StreamOption::Raw` 绕过 OEM 双重回声消除，并为长会话启用 AEC3 `has_clock_drift`；**Linux** 侧 PulseAudio/PipeWire 采集在流错误时自动重开恢复。持续采集断流或 ASR 连续报错会通过 `card.emit` 在 Web 顶部全局告警横幅显式提示（CC 专注模式下同样可见），恢复后以 `ttl_sec=0` 自动消警。Windows 采集端与服务端分别核对版本：当前构建支持 `--version`（旧下载可用 `Get-FileHash` 对照发布页校验和）；启动日志报告 `aec_requested`，看到后续 `WebRTC AEC3 echo cancellation active on mic` 表示双轨设备已打开并接入滤波器。

| 选项 | 默认值 | 用途 |
|---|---|---|
| `--server <URL>` | `http://127.0.0.1:8765`（`SIDEAR_SERVER`） | Sidear 服务地址（`http(s)://` 或 `ws(s)://`） |
| `--session <ID>` | `default`（`SIDEAR_SESSION`） | 目标 Sidear 会话 ID |
| `--sys` / `--no-sys` | `--sys`（开启） | 开关系统回环采集（`track=sys`、`role=ambient`） |
| `--sys-device <NAME>` | 系统默认 monitor | 指定回环设备/monitor 名（Linux 优先 `@DEFAULT_MONITOR@`，回退 `RDPSink.monitor`） |
| `--include-pid <PID>` | 未设置（排己进程树） | Windows 指定采集单进程树 PID（`INCLUDE_TARGET_PROCESS_TREE`） |
| `--mic` / `--no-mic` | `--no-mic`（关闭） | 连续环境麦克风采集（与 `--sys` 同开时自动启用 WebRTC AEC3 消除外放回声） |
| `--mic-device <NAME>` | 系统默认麦克风 | 指定麦克风设备名 |
| `--aec` / `--no-aec` | `--aec`（双轨默认开启） | 纯 Rust WebRTC AEC3 回声消除（用 `sys` 作远端参考消除 `mic` 外放串音） |
| `--play` / `--no-play` | `--play`（开启） | 单一播报权 `<25ms` 可打断 `media.out` 播放器 |
| `--ptt` / `--no-ptt` | `--ptt`（开启） | 私有 `?role=query` PTT 轨（按下打断播报，松开发送 `{"type":"eos"}`） |
| `--ptt-key <KEY>` | `F9`（Win）/ `Enter`（Linux） | PTT 触发键（Windows `WH_KEYBOARD_LL` 全局热键，Linux 终端切换） |
| `--duck <0.0..=1.0>` | 未设置 | Windows 侧运行期压低其他应用音量比例（退出或崩溃重启自动恢复） |
| `--chunk-ms <10..=200>` | `20` | 采集 PCM 帧长（毫秒，`20 ms` = 640 字节 @ 16 kHz 单声道 PCM16LE） |

> **单一播报权默认策略**：`sidear-io` 独占 `media.out` 音频播报（默认 `--play` 开启、Windows 排己进程树、Linux 播报期间 + 150ms 尾音半双工防自激门控且默认 `--no-mic`），浏览器 Web UI 音频播报默认**关闭（静音）**，从物理上防止 AI 语音经系统回环再次进入 ASR。

### 4. 离线检查与测试（无需真实 API Key）

```bash
uv run --frozen ruff check .
uv run --frozen ruff format --check src tests
uv run --frozen ty check src
uv run --frozen pytest
cd web && npm run lint && npm run typecheck && npm test && npm run build
cd sidear-io && cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings && cargo test --locked
cd desktop/src-tauri && cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings && cargo test --locked
```

---

## 接口契约（HTTP / SSE / WebSocket / MCP）

默认本地地址：`http://127.0.0.1:8765`。未知 `session_id` 在 REST/SSE 端点返回 **HTTP `404`**，WebSocket 以状态码 **`4404`** 关闭。

| 接口 | 用途 |
|---|---|
| `GET /api/health` | 健康检查与版本信息 |
| `GET / POST /api/sessions`、`DELETE /api/sessions/{session_id}` | 列出、创建（必填 `session_id`，成功返回 `201`，缺失返回 `422`，重复返回 `409`）或关闭并移除受管会话（同步停止关联 runtime） |
| `GET /api/sessions/{session_id}/snapshot` | 冻结会话快照：`{session_id, last_seq, speakers, segments, states, cards, inputs}`（已清理过期 TTL 卡片） |
| `WS /ws/sessions/{session_id}/events?since_seq=0` | 实时语义 JSON 事件流（默认不含 `audio.chunk`） |
| `GET /api/sessions/{session_id}/events?since_seq=0` | SSE 回退事件流（`text/event-stream`，默认不含 `audio.chunk`） |
| `WS /ws/sessions/{session_id}/audio/{track}?role=ambient\|query` | 持久二进制 PCM16LE 音频接入（非法 role 关闭 `1008`、非法文本关闭 `1003`；JSON `{"type":"eos"}` 不关连接冲刷；单写者保护确保旧连接迟到断开不会向活轨误发 `audio.eos`） |
| `POST /api/sessions/{session_id}/inputs` | 提交交互文字/语音提问 `{text, modality?, target?, reply_to?}`，广播 `user.input` |
| `POST /api/sessions/{session_id}/state/{namespace}` | 合并或替换持久滚动状态 `{patch, mode?, source?}`，广播 `state.patch` |
| `PUT / DELETE /api/sessions/{session_id}/context/{name}` | 挂载/更新（`{content}`）或删除会话上下文文档（简历、JD、讲义、话术库） |
| `POST /api/sessions/{session_id}/speakers/{speaker_id}` | 改名、设置/清空 `role`、改色或合并/解并（`merge_into`），广播 `speaker.updated` |
| `POST /api/sessions/{session_id}/segments/{seg_id}/speaker` | 将单条字幕改标为 `{speaker_id}`，广播 `speaker.updated(seg_id=...)`（Web 端实时热同步） |
| `POST /api/sessions/{session_id}/cards` | 推送或按可选 `card_id` 幂等更新（支持 `reply_to`、`ttl_sec`；`ttl_sec=0` 移除/消警既有 `card_id`），广播 `card.emit` |
| `GET /api/sessions/{session_id}/media/{media_id}` | 从纯内存 `MediaStore` 渐进式流式分发播报音频（`Cache-Control: no-store`、`X-Sidear-Channel`、可选 `X-Sidear-Sample-Rate`） |
| `POST /api/sessions/{session_id}/media/stop` | 取消活跃 `MediaStore` 音频流并广播打断事件 `media.out(action="stop")`（`{channel?, media_id?}`） |
| `GET /api/sessions/{session_id}/export?format=md\|json` | 将实时会话快照导出为渲染后的 Markdown（`text/markdown` 附件，默认；可选 `include_cards=false`）或 JSON（未知会话 `404`，非法格式 `422`） |
| `POST /mcp`（`sidear serve` 提供 Streamable HTTP，或 `sidear mcp` 提供 stdio） | `McpBridge` 提供的 9 个 Live MCP 工具：`session_get_transcript`（支持 `recent_sec`、`since_seq`、`query`）、`session_get_speakers`、`session_get_state`、`session_get_context`、`session_get_inputs`、`session_patch_state`、`session_emit_card`（支持 `reply_to`）、`session_update_speaker`（支持可选 `seg_id` 单句改标）、`session_emit_media` |

---

## 隐私与安全默认策略

- **原始音频与私有 `query` 轨默认纯内存（关会即焚）**：`AudioRingBuffer` 与 `MediaStore` 默认仅驻留内存，会话关闭即销毁；`--record` 落盘 WAV 严格默认关闭，且即便开启也会默认跳过 `TrackRole.QUERY`（私有 PTT）轨道。
- **单一播报权（Single Playback Authority）**：Web UI 的 `media.out` 音频播报默认**关闭（静音）**，避免启用宿主机回环侧车时触发 `TTS → 系统回环 → ASR` 死循环。
- **外部 Agent 强制只读沙箱**：对方口述语音属于不可信输入。所有通过 `McpBridge` 接入 Sidear 的外部 CLI Agent（如 `agy` / `codex`）必须运行在严格只读沙箱加工具白名单中，防止语音提示词注入触发本地文件修改或危险命令。
- **默认仅监听本机回环地址**：默认绑定 `127.0.0.1`，跨机部署时需前置 TLS 与鉴权代理。

详见 [SECURITY.md](SECURITY.md)。

---

## 文档与许可证

- [design/user-design.md](design/user-design.md) — 用户设计锚点（产品形态、核心原则与界面基准）
- [design/README.md](design/README.md) — 设计文档总索引、代码目录说明与历史迭代归档
- [design/architecture.md](design/architecture.md) — 根架构设计稿与事件契约
- [design/server-boundaries.md](design/server-boundaries.md) — 服务端扩展边界、单一装配路径与千问流式分人
- [design/app-api.md](design/app-api.md) — 桌面端、手机端与 CLI 会话、质量、诊断与配对接口契约
- [design/desktop-client.md](design/desktop-client.md) — 客户端三层架构（`sidear-io` / `desktop` / `web`）与多端本机构建说明
- [design/v1-foundation.md](design/v1-foundation.md) — v1 基础架构蓝图：8 场景 × 7 积木、L0→L3 路线、不变量与已核实平台约束
- [desktop/README.md](desktop/README.md) — 桌面 App 开发、Windows NSIS 打包与配置路径
- [deploy/README.md](deploy/README.md) — Linux Docker 部署、配对管理与知情同意诊断留样
- [benchmarks/README.md](benchmarks/README.md) — 离线本地音色分人回归脚本与基线数据
- [AGENTS.md](AGENTS.md) — 开发者与编程 Agent 速查手册与核心不变量
- [CONTRIBUTING.md](CONTRIBUTING.md) — 贡献流程与提交前门禁
- [SECURITY.md](SECURITY.md) — 音频隐私、只读 Agent 沙箱策略与安全漏洞报告渠道
- [LICENSE](LICENSE) — 基于 MIT 协议开源
