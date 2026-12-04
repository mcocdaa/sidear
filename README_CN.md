<div align="center">

# Sidear

**耳朵的 Sidecar —— 实时多模态音频-语义流内核。**

[![CI](https://github.com/mcocdaa/sidear/actions/workflows/ci.yml/badge.svg)](https://github.com/mcocdaa/sidear/actions/workflows/ci.yml)
[![Python 3.12+](https://img.shields.io/badge/Python-3.12%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![TypeScript Web Sink](https://img.shields.io/badge/Web%20Sink-TypeScript%20%2B%20Vite-3178C6?style=flat-square&logo=typescript&logoColor=white)](web/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue?style=flat-square)](LICENSE)

[**English**](README.md) · [**简体中文**](README_CN.md)

</div>

---

Sidear 是一个本地优先、可平滑切换远端 C/S 模式的 Python **实时音频-语义流内核**与极简 Web Sink，用于将实时采集或回放音频转化为低延迟无障碍字幕、伴侣状态卡片、Agent 实时上下文与独立解说音轨。核心铁律：**内核零双路径**。

## 架构：单路径流内核

所有能力差异——本地或远端、离线回放或实时采集、传统 ASR 或原生音频 LLM、轻量 BYO API 或外部 CLI Agent、实时字幕或 TTS 播报——全部收口为 **3 个基类（`Source` / `Processor` / `Sink`）** 的插件子类，运行在同一条事件总线上。

```mermaid
flowchart LR
    SRC["Source 插件群 (WAV 回放 / WS 音频 / 实时采集)"] -->|"PCM16LE 16kHz"| CORE

    subgraph CORE["Sidear Core 单路径内核 (Python)"]
        BUF["AudioRingBuffer (默认纯内存, audio_ref 寻址)"]
        BUS["EventBus (6 组核心事件 + 统一 GatePolicy)"]
        STATE["SessionContext (说话人映射 + 持久状态 + 卡片)"]
    end

    CORE <-->|"统一订阅 + Gate + 回写"| PROC["Processor 插件群 (ASR / LLM / MCP / Agent / TTS / Audio-LLM)"]
    CORE -->|"只读推流 WS / SSE"| SINK["Sink 插件群 (CC 字幕 / 伴侣 HUD / 音频解说 / 归档)"]
```

### 核心设计铁律

- **内核零双路径**：只认 3 个插件基类（`Source`、`Processor`、`Sink`）与 6 组核心事件（`audio.chunk`、`transcript.delta` / `transcript.final`、`speaker.updated`、`state.patch`、`card.emit`、`media.out`）。
- **原始音频不进 JSON 总线**：高频 16 kHz 单声道 PCM16LE 音频留在 `AudioRingBuffer`，总线上仅流转轻量 `audio_ref` 指针（`{track}:{start_byte}:{end_byte}`）。
- **纯本地 = C/S 特例**：默认连接 `127.0.0.1:8765`，将地址替换为远端服务即可切换跨 OS 客户端/服务端模式，内核代码零分叉。
- **统一门控（`GatePolicy`）**：所有 `Processor` 共享内置 `cooldown_ms`、`min_chars`、`predicate` 与 `single_flight` 待处理事件合并机制，避免慢速 LLM/Agent 插件造成队列积压。
- **多轨说话人默认隔离 + 回溯合并**：默认按轨道加前缀（`mic:spk_1`、`sys:spk_1`、`file:spk_1`），随时通过 `speaker.updated` 改名或跨轨合并，历史字幕同步刷新。

完整设计稿与时序图请阅读 [design/architecture.md](design/architecture.md)。

---

## 同一条总线支撑的典型场景

- **无障碍实时 CC 字幕**：高对比度、低延迟、支持 `aria-live` 的实时字幕流与无干扰 **CC 专注模式**，点击说话人标签即可行内改名或合并。
- **面试官副驾驶（`agy` / `codex` Live MCP）**：通过实时 MCP 桥接终端里的 `agy` / `codex`（强制**只读沙箱**），结合实时字幕与简历/本地代码库，通过 `state.patch` 持续更新候选人画像与 Rubric，并通过 `card.emit` 推送实时追问建议。
- **实时术语解释卡片**：挂载轻量 BYO 快速 LLM `Processor`，经 `GatePolicy` 节流后在字幕旁弹出简明术语与背景卡片。
- **“足球解说”独立 TTS 播报模式**：由解说 `LLMProcessor` + `TTSProcessor` 产出 `media.out` 事件，通过 `AudioOutSink` 在独立音轨播放实时解说。
- **原生 Audio-LLM 无缝演进**：由于 `audio.chunk` 直接携带 `AudioRingBuffer` 的 `audio_ref` 指针，未来的 `AudioLLMProcessor` 可直接订阅音频并输出卡片或语音，无需在内核维护传统 ASR 与原生音频 LLM 两套路径。

---

## v0 已实现范围 vs. 后续插件路线图

v0 聚焦跑通最短、干净的单路径端到端闭环，避免在主干成熟前引入垂域膨胀。

| 层级 | v0 已实现 | 后续路线图（独立插件，内核零改动） |
|---|---|---|
| **Core 内核** | `AudioRingBuffer`（默认纯内存 + 可选落盘 WAV）、`EventBus` + `GatePolicy`（含 `single_flight` 合并）、`SessionContext` + `SpeakerRegistry`、`Source` / `Processor` / `Sink` 三大基类、`SidearRuntime` | 多会话持久化与插件清单加载器 |
| **Source 输入源** | `FileReplaySource`（WAV 实时/加速回放）、WebSocket 二进制 PCM16LE 推流（`/ws/sessions/{id}/audio/{track}`） | `LiveCaptureSource`（macOS ScreenCaptureKit / CoreAudio Tap、Windows WASAPI Loopback、Linux PipeWire 进程级采集） |
| **Processor 处理器** | `DeepSeekASRProcessor`（BYO DeepSeek ASR API、按轨 RMS VAD 分句、delta/final 字幕）、`McpBridgeProcessor`（面向 `agy` / `codex` 与标准 MCP 客户端的实时桥接） | 原生说话人分离 `ASRProcessor` / `DiarizationProcessor`（Soniox、阿里云 Paraformer、Deepgram）、`LLMProcessor` 插件包（术语卡、滚动纪要、面试官 Rubric）、`AgentProcessor`（受控只读沙箱执行器）、`TTSProcessor`、原生 `AudioLLMProcessor` |
| **Sink 消费端与 UI** | FastAPI HTTP/SSE/WS 服务 + 极简 Vite/TypeScript Web Sink（`web/`：实时 CC 字幕、CC 专注模式、说话人行内改名/合并、可折叠伴侣卡片栏） | `AudioOutSink`（独立解说音轨）、`ArchiveSink`（导出 Markdown / 推送 [MeetFlow](https://github.com/mcocdaa/MeetFlow)）、轻量桌面悬浮壳 |

---

## 快速开始（BYO API）

### 环境要求

- **Python 3.12+** 与 [`uv`](https://docs.astral.sh/uv/)
- **Node.js 22+**（仅构建或开发 `web/` 前端时需要）
- 可选 BYO API Key（例如配置 `DEEPSEEK_API_KEY` 启用 DeepSeek ASR；离线测试与本地回放无需任何 API Key）

### 1. 安装与配置

```bash
git clone https://github.com/mcocdaa/sidear.git
cd sidear

uv sync
cp .env.example .env
# 编辑 .env 填入 DEEPSEEK_API_KEY=...（切勿提交 .env）
```

构建 Web Sink 静态资源（由 FastAPI 服务在 `/` 直接托管）：

```bash
cd web
npm install
npm run build
cd ..
```

### 2. 启动与回放

```bash
# 启动 Sidear HTTP / SSE / WebSocket 服务（默认 http://127.0.0.1:8765）
uv run sidear serve

# 通过单路径流水线回放本地 WAV 音频
uv run sidear replay path/to/audio.wav
```

若需要前端热更新开发（`http://localhost:5173`，自动将 `/api` 和 `/ws` 代理至 `127.0.0.1:8765`）：

```bash
cd web && npm run dev
```

### 3. 离线检查与测试（无需真实 API Key）

```bash
uv run ruff check .
uv run pytest
cd web && npm run typecheck && npm run build
```

---

## 接口契约（HTTP / SSE / WebSocket）

默认本地地址：`http://127.0.0.1:8765`

| 接口 | 用途 |
|---|---|
| `GET /api/health` | 健康检查与版本信息 |
| `GET /api/sessions/{session_id}/snapshot` | 获取当前会话快照（`last_seq`、`speakers`、`segments`、`states`、`cards`） |
| `WS /ws/sessions/{session_id}/events?since_seq=0` | 实时 JSON 事件推流 |
| `GET /api/sessions/{session_id}/events?since_seq=0` | SSE 回退事件流（`text/event-stream`） |
| `WS /ws/sessions/{session_id}/audio/{track}` | 二进制 PCM16LE 16 kHz 单声道音频推流（`mic`、`sys`、`file` 等） |
| `POST /api/sessions/{session_id}/speakers/{speaker_id}` | 修改说话人姓名/角色/颜色或跨轨合并（`merge_into`），广播 `speaker.updated` |
| `POST /api/sessions/{session_id}/cards` | 推送瞬时伴侣卡片，广播 `card.emit` |

---

## 隐私与安全默认策略

- **原始音频默认纯内存（关会即焚）**：`AudioRingBuffer` 默认仅在内存中环形缓冲，会话关闭即销毁；仅在显式开启录制选项时才会将原始 WAV 落盘。
- **外部 Agent 强制只读沙箱**：对方口述语音属于不可信输入。所有接入 Sidear 的外部 CLI Agent（如 `agy` / `codex`）必须运行在严格只读沙箱中，防止语音提示词注入触发本地文件修改或危险命令。
- **默认仅监听本机回环地址**：默认绑定 `127.0.0.1`，跨机部署时需前置 TLS 与鉴权代理。

详见 [SECURITY.md](SECURITY.md)。

---

## 文档与许可证

- [design/architecture.md](design/architecture.md) — 根架构设计稿与事件契约
- [AGENTS.md](AGENTS.md) — 开发者与编程 Agent 速查手册与核心不变量
- [CONTRIBUTING.md](CONTRIBUTING.md) — 贡献流程与提交前门禁
- [SECURITY.md](SECURITY.md) — 音频隐私、只读 Agent 沙箱策略与安全漏洞报告渠道
- [LICENSE](LICENSE) — 基于 MIT 协议开源
