<div align="center">

# Sidear

**耳朵的 Sidecar —— 实时多模态音频-语义流内核。**

[![CI](https://github.com/mcocdaa/sidear/actions/workflows/ci.yml/badge.svg)](https://github.com/mcocdaa/sidear/actions/workflows/ci.yml)
[![Python 3.12+](https://img.shields.io/badge/Python-3.12%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![Web Sink](https://img.shields.io/badge/Web%20Sink-Preact%20%2B%20TS%20%2B%20Vite-673AB8?style=flat-square&logo=preact&logoColor=white)](web/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue?style=flat-square)](LICENSE)

[**English**](README.md) · [**简体中文**](README_CN.md)

</div>

---

Sidear 是一个本地优先、可平滑切换远端 C/S 模式的 Python **实时音频-语义流内核**与轻量 Preact Web Sink，用于将实时采集或回放音频转化为低延迟无障碍字幕、伴侣状态卡片、Agent 实时上下文与独立解说音轨。核心铁律：**内核零双路径、零伪继承**。

## 架构：单路径内核 + 外部传输层

Sidear 清晰划分为三层：**Core 流内核**（`AudioRingBuffer` + `EventBus` + `SessionContext` / `SpeakerRegistry` / `SessionManager` + `SidearRuntime`）、**外部传输层**（`server.py` HTTP/SSE/WS 与 `mcp_bridge.py` Live MCP，基于 `SessionManager`），以及 **3 个纯插件基类**（`Source` / `Processor` / `Sink`）。

```mermaid
flowchart LR
    SRC["Source 插件群 (WAV 回放 / WS 音频 / 实时采集)"] -->|"PCM16LE 16kHz + audio.eos"| CORE

    subgraph CORE["Sidear Core 单路径内核 (Python)"]
        BUF["AudioRingBuffer (默认纯内存, audio_ref 寻址)"]
        BUS["EventBus (6 组核心事件 + 统一 GatePolicy)"]
        STATE["SessionContext / SessionManager (说话人映射 + 持久状态 + 卡片)"]
    end

    CORE <-->|"显式订阅 + Gate + 回写"| PROC["Processor 插件群 (ASR / LLM / Agent / TTS / Audio-LLM)"]
    CORE -->|"进程内只读订阅"| SINK["Sink 插件群 (CLI 字幕 / 音频解说 / 归档)"]
    CORE <-->|"SessionManager 读写 / 只读推流"| TRANS["外部传输层 (server.py HTTP/SSE/WS & McpBridge Live MCP)"]
    TRANS -->|"只读推流 WS / SSE"| WEB["Web Sink (Preact + TS 瘦前端, <1k LOC)"]
    TRANS <-->|"stdio / Streamable HTTP /mcp"| MCP["外部 MCP 客户端 (agy / codex)"]
```

### 核心设计铁律

- **诚实分层、内核零双路径**：由 Core、外部传输层（`server.py` 与 `src/sidear/mcp_bridge.py` 中的 `McpBridge`，不做伪 `Processor` 继承）及 3 个对称插件基类（`Source.run(ctx)`、`Processor.on_event(ctx, event)`、`Sink.on_event(ctx, event)`）组成，流转 6 组核心事件（`audio.chunk` / `audio.eos`、`transcript.delta` / `transcript.final`、`speaker.updated`、`state.patch`、`card.emit`、`media.out`）。
- **`audio.chunk` 瞬时派发 + `audio.eos` 干净冲刷**：16 kHz 单声道 PCM16LE 留在 `AudioRingBuffer` 中以 `audio_ref`（`{track}:{start_byte}:{end_byte}`）寻址。高频 `audio.chunk` 仅实时派发给订阅处理器，不进语义历史 `_log`、默认不推送至 UI WS/SSE 流，避免长会议驱逐字幕/卡片或洪泛前端；`FileReplaySource` 结束与 `ws_ingest` 断连均会发出 `audio.eos`，驱动 ASR 立即冲刷尾音。
- **显式通配与统一门控（`GatePolicy`）**：`subscribes = ()` 默认不匹配任何事件，通配须显式声明 `("*",)`。所有 `Processor` 共享内置 `cooldown_ms`、`min_chars`、`predicate` 与 `single_flight` 单飞合并，防止慢速 LLM/Agent 积压队列。
- **纯本地 = C/S 特例 + v0 严格会话查表**：默认连接 `127.0.0.1:8765`，替换远端地址即切换 C/S 模式；访问未注册的 `session_id` 严格返回 HTTP `404` / WS `4404`（`McpBridge` 抛 `ValueError`），绝不静默生成空死会话。
- **多轨说话人默认隔离 + 回溯合并/解并**：默认按轨道加前缀（`mic:spk_1`、`sys:spk_1`、`file:spk_1`）并统一 8 色调色板，随时通过 `speaker.updated` 改名、跨轨合并或解并（`merge_into: ""`），历史字幕同步刷新。

完整设计稿与时序图请阅读 [design/architecture.md](design/architecture.md)。

---

## 同一条总线支撑的典型场景

- **无障碍实时 CC 字幕**：高对比度、低延迟、支持 `aria-live` 的实时字幕流与无干扰 **CC 专注模式**，点击说话人标签即可行内改名、合并或解并。
- **面试官副驾驶（`agy` / `codex` Live MCP）**：通过 `McpBridge`（`stdio` 或 Streamable HTTP `/mcp`）连接处于**只读沙箱**中的 `agy` / `codex`，读取实时字幕与上下文文档，通过 `state.patch` 更新候选人画像与 Rubric，并通过 `card.emit` 推送追问建议。
- **实时术语解释卡片**：挂载轻量 BYO 快速 LLM `Processor`，经 `GatePolicy` 节流后在字幕旁弹出简明术语与背景卡片。
- **“足球解说”独立 TTS 播报模式**：由解说 `LLMProcessor` + `TTSProcessor` 产出 `media.out` 事件，通过 `AudioOutSink` 在独立音轨播放实时解说。
- **原生 Audio-LLM 无缝演进**：由于 `audio.chunk` 直接携带 `AudioRingBuffer` 的 `audio_ref` 指针，未来的 `AudioLLMProcessor` 可直接订阅原始音频并输出卡片或语音，内核无需维护两套路径。

---

## v0 已实现范围 vs. 后续插件路线图

v0 聚焦干净、可冻结的单路径端到端主干，避免在契约稳定前引入垂域膨胀。

| 层级 | v0 已实现 | 后续路线图（独立插件，内核零改动） |
|---|---|---|
| **Core 内核** | `AudioRingBuffer`（默认纯内存 + 可选落盘 WAV）、`EventBus`（`audio.chunk` 瞬时派发、显式 `("*",)` 通配、有界 UI 流、原子 `seq`）+ `GatePolicy`、`SessionContext` + `SpeakerRegistry` + `SessionManager`、对称 `Source` / `Processor` / `Sink` 基类、`SidearRuntime` | 多会话持久化与插件清单加载器 |
| **外部传输层** | `server.py`（FastAPI HTTP/SSE/WS，未知会话严格 `404`/`4404`）、`McpBridge`（`src/sidear/mcp_bridge.py`，基于 `stdio` 或 `/mcp` 提供 6 个实时会话工具） | 多租户鉴权远端网关 |
| **Source 输入源** | `FileReplaySource`（后台线程解码 WAV + `audio.eos`）、WebSocket 二进制 PCM16LE 推流（`/ws/sessions/{id}/audio/{track}`，断连发 `audio.eos`） | `LiveCaptureSource`（macOS ScreenCaptureKit / CoreAudio Tap、Windows WASAPI Loopback、Linux PipeWire） |
| **Processor 处理器** | `DeepSeekASRProcessor`（BYO DeepSeek ASR API、按轨 RMS VAD 与 `audio.eos` 按轨并发冲刷）、`MockASRProcessor`（离线确定性 ASR） | 原生说话人分离 `ASRProcessor`（Soniox、Paraformer、Deepgram）、`LLMProcessor` 插件包（术语卡、纪要、Rubric）、`AgentProcessor`（受控只读沙箱）、`TTSProcessor`、`AudioLLMProcessor` |
| **Sink 与瘦前端** | `CliSubtitleSink`（终端 ANSI 实时字幕）+ 轻量 **Preact + TypeScript + Vite Web Sink**（`web/`，<1,000 LOC：实时 CC 字幕、CC 专注模式、说话人改名/合并/解并、可折叠伴侣卡片栏） | `AudioOutSink`（独立解说音轨）、`ArchiveSink`（Markdown / [MeetFlow](https://github.com/mcocdaa/MeetFlow) 归档）、可选桌面悬浮壳 |

---

## 快速开始（BYO API）

### 环境要求

- **Python 3.12+** 与 [`uv`](https://docs.astral.sh/uv/)
- **Node.js 22+**（仅构建或开发 `web/` 前端时需要）
- 可选 BYO API Key（例如配置 `DEEPSEEK_API_KEY` 启用 DeepSeek ASR；离线测试与 `--asr mock` 无需任何 API Key）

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

> 提示：本地运行建议加上 `uv run --frozen ...`，可直接使用锁定的依赖环境而不改写 `uv.lock`。

```bash
# 1. 启动唯一的 HTTP / SSE / WS + Web Sink + Streamable HTTP /mcp 服务（默认 http://127.0.0.1:8765）
uv run --frozen sidear serve

#    或在同一服务中回放本地 WAV 并通过 Web UI + /mcp 实时查看（加 --asr mock --fast 可离线演示）
uv run --frozen sidear serve --replay path/to/audio.wav

# 2. 纯本地 CLI 回放（FileReplaySource -> Core -> ASR -> CliSubtitleSink，不启动 HTTP 服务）
uv run --frozen sidear replay path/to/audio.wav --asr mock --fast

# 3. 纯 stdio Live MCP 服务（供 agy / codex 接入；Streamable HTTP /mcp 请使用 sidear serve）
uv run --frozen sidear mcp
```

| 命令 | 职责 | 选项 |
|---|---|---|
| `sidear serve` | 唯一 HTTP/WS/SSE/Web Sink + Streamable HTTP `/mcp` 服务（含 Web UI 实时回放） | `[--host 127.0.0.1] [--port 8765] [--session default] [--asr auto\|deepseek\|mock\|none] [--replay WAV] [--fast] [--hold/--no-hold] [--track file] [--chunk-ms 500] [--record DIR] [--no-mcp] [--no-cli-sink] [--no-deltas] [--context KEY=PATH]` |
| `sidear replay <wav>` | 纯本地 CLI 回放（不启动 HTTP 服务） | `[--asr deepseek\|mock] [--fast\|--realtime] [--track file] [--chunk-ms 500] [--record DIR] [--session default] [--no-deltas] [--context KEY=PATH]` |
| `sidear mcp` | 纯 `stdio` Live MCP 服务（供 `agy` / `codex` 接入） | `[--session default] [--replay WAV] [--asr deepseek\|mock] [--fast] [--context KEY=PATH]` |

若需要前端热更新开发（`http://localhost:5173`，自动将 `/api` 和 `/ws` 代理至 `127.0.0.1:8765`）：

```bash
cd web && npm run dev
```

### 3. 离线检查与测试（无需真实 API Key）

```bash
uv run --frozen ruff check .
uv run --frozen pytest
cd web && npm run typecheck && npm run build
```

---

## 接口契约（HTTP / SSE / WebSocket / MCP）

默认本地地址：`http://127.0.0.1:8765`。v0 下未知 `session_id` 在 REST/SSE 端点返回 **HTTP `404`**，WebSocket 以状态码 **`4404`** 关闭。

| 接口 | 用途 |
|---|---|
| `GET /api/health` | 健康检查与版本信息 |
| `GET /api/sessions/{session_id}/snapshot` | 冻结会话快照：`{session_id, last_seq, speakers, segments, states, cards}`（已清理过期 TTL 卡片） |
| `WS /ws/sessions/{session_id}/events?since_seq=0` | 实时语义 JSON 事件流（默认不含 `audio.chunk`） |
| `GET /api/sessions/{session_id}/events?since_seq=0` | SSE 回退事件流（`text/event-stream`，默认不含 `audio.chunk`） |
| `WS /ws/sessions/{session_id}/audio/{track}` | 二进制 PCM16LE 16 kHz 单声道音频接入（`mic`、`sys`、`file` 等；断连自动发 `audio.eos`） |
| `POST /api/sessions/{session_id}/speakers/{speaker_id}` | 改名、设置/清空 `role`、改色或合并/解并（`merge_into`），广播 `speaker.updated` |
| `POST /api/sessions/{session_id}/cards` | 推送（或按可选 `card_id` 幂等更新）瞬时伴侣卡片，广播 `card.emit` |
| `POST /mcp`（`sidear serve` 提供 Streamable HTTP，或 `sidear mcp` 提供 stdio） | `McpBridge` 提供的 6 个 Live MCP 工具：`session_get_transcript`、`session_get_speakers`、`session_get_state`、`session_get_context`、`session_patch_state`、`session_emit_card` |

---

## 隐私与安全默认策略

- **原始音频默认纯内存（关会即焚）**：`AudioRingBuffer` 默认仅在内存中环形缓冲，会话关闭即销毁；仅在显式开启 `--record` 时才会将原始 WAV 落盘。
- **外部 Agent 强制只读沙箱**：对方口述语音属于不可信输入。所有通过 `McpBridge` 接入 Sidear 的外部 CLI Agent（如 `agy` / `codex`）必须运行在严格只读沙箱中，防止语音提示词注入触发本地文件修改或危险命令。
- **默认仅监听本机回环地址**：默认绑定 `127.0.0.1`，跨机部署时需前置 TLS 与鉴权代理。

详见 [SECURITY.md](SECURITY.md)。

---

## 文档与许可证

- [design/architecture.md](design/architecture.md) — 根架构设计稿与事件契约
- [AGENTS.md](AGENTS.md) — 开发者与编程 Agent 速查手册与核心不变量
- [CONTRIBUTING.md](CONTRIBUTING.md) — 贡献流程与提交前门禁
- [SECURITY.md](SECURITY.md) — 音频隐私、只读 Agent 沙箱策略与安全漏洞报告渠道
- [LICENSE](LICENSE) — 基于 MIT 协议开源
