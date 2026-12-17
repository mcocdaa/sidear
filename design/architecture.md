# Sidear — 根架构设计稿（单路径 · 插件化）

> **文档归属（AI 派生架构）**：产品意图、界面基准与核心原则以[用户设计](user-design.md)为准；完整设计索引与仓库布局见[设计文档索引](README.md)。

服务装配、权限、配对和诊断的扩展约定见[服务端的扩展边界](server-boundaries.md)，对外协议见[会话接口](app-api.md)，桌面 App、采音侧车与共享网页实现见[客户端架构](desktop-client.md)。

> **一句话定位**：**Sidear（耳朵的 Sidecar）** 是一个本地优先、可平滑切换远端的**实时音频-语义流内核**。
> **核心铁律：内核零双路径、零伪继承。** 系统由三层清晰构成：**Core 流内核**（`AudioRingBuffer` + `MediaStore` + `EventBus` + `SessionContext` / `SpeakerRegistry` / `SessionManager` + `SidearRuntime`）、**外部传输层**（`server.py` HTTP/SSE/WS 与 `mcp_bridge.py` Live MCP，基于 `SessionManager`），以及 **3 个纯插件基类**（`Source` / `Processor` / `Sink`）。
> **v1 演进蓝图**：8 场景 × 7 正交积木、L0→L3 严格依赖序、不可妥协不变量（排己回环 + 单一播报权、`ambient`/`query` 边界、`MediaStore` 抢占、只读 Agent 沙箱）与已核实平台约束，见 [v1-foundation.md](v1-foundation.md)。

---

## 1. 唯一主干：单路径流架构

```mermaid
flowchart LR
    SRC["Source 插件群 (WAV 回放 / WS 音频 / 实时采集)"] -->|"PCM16LE 16kHz + audio.eos"| CORE

    subgraph CORE["Sidear Core (Python)"]
        BUF["AudioRingBuffer & MediaStore (默认纯内存, audio_ref / media_id)"]
        BUS["EventBus (7 组 / 9 规范事件 + GatePolicy)"]
        STATE["SessionContext / SessionManager (Speakers + State + Cards + Inputs)"]
    end

    CORE <-->|"显式订阅 + Gate + 回写"| PROC["Processor 插件群 (ASR / LLM / Agent / TTS / Audio-LLM)"]
    CORE -->|"进程内只读订阅"| SINK["Sink 插件群 (CLI 字幕 / 音频播报 / 归档)"]
    CORE <-->|"SessionManager 读写 / 只读推流"| TRANS["外部传输层 (server.py HTTP/SSE/WS & McpBridge Live MCP)"]
    TRANS -->|"WS / SSE (不含 audio.chunk)"| WEB["Web Sink (Preact + TS 共享前端)"]
    TRANS <-->|"stdio / Streamable HTTP /mcp"| AGENT["外部 MCP 客户端 (agy / codex)"]
```

- **纯本地 = C/S 特例**：客户端默认连 `127.0.0.1:8765`，换成远端地址即切换跨 OS 桌面端+服务端模式，内核代码零分叉。
- **音频不进 JSON 总线，高频流不污染 `_log`**：原始输入 PCM16LE（默认 16 kHz 单声道，支持 per-track `sample_rate`）留在 `AudioRingBuffer`，输出音频正文走纯内存流式 `MediaStore`（`GET /api/sessions/{id}/media/{media_id}`）。总线上仅流转轻量指针/控制事件：`audio.chunk` 与 `transcript.delta` 均**不进入语义历史 `_log`**（仍实时派发给订阅者；`audio.chunk` 默认不推送至 UI WS/SSE 流，活跃未定稿段保留在 `snapshot()["segments"]`），确保长会议绝不驱逐字幕/卡片或洪泛前端。
- **轨道角色与隐私边界（`TrackRole`）**：`ambient`（默认：`sys`/`mic`/`file`/`game`）进入转录与说话人映射；`query`（私有 PTT 语音提问）默认豁免 `--record` 落盘、绝不污染 `transcript.*` 与 `SpeakerRegistry`，在 `audio.eos`（含长连接 WS 的 JSON `{"type":"eos"}`）时直接产出 `user.input(modality="voice")`。
- **严格会话查表与生命周期接管**：HTTP/SSE 访问未注册 `session_id` 返回 `404`，WebSocket（`/events` 与 `/audio/{track}`）以 close code `4404` 关闭，`McpBridge` 抛出 `ValueError`，绝不静默创建“空死会话”；`SessionManager` 统一托管 `SidearRuntime` 生命周期与 `/api/sessions` 增删查。

---

## 2. 3 个纯插件基类 + 外部传输层（零双路径、零伪继承）

```mermaid
flowchart TD
    S["基类: Source (输入源)"]
    S --> S1["FileReplaySource (本地 WAV 回放 + audio.eos)"]
    S --> S2["自定义 Source 插件 (扩展本地/远端音频流)"]

    P["基类: Processor (统一 Gate: 过滤/冷却/单飞)"]
    P --> P1["ASR Processor + 可选本地分人"]
    P --> P2["AudioLLMProcessor (路线图: 订阅 audio -> 直出卡片/解说)"]
    P --> P3["LLMProcessor (BYO Fast API: notes / qa / secretary)"]
    P --> P4["AgentProcessor (只读隔离沙箱 Codex 慢轨代理)"]
    P --> P5["TTSProcessor (流式 TTS -> 吐 media.out 音频)"]

    K["基类: Sink (进程内只读消费与呈现)"]
    K --> K1["CliSubtitleSink (终端 ANSI 实时字幕)"]
    K --> K2["JsonlArchiveSink (可选无损 JSONL 归档 + Markdown 导出)"]
    K --> K3["自定义 Sink 插件 (进程内音频/下游同步)"]

    T["外部传输层 (基于 SessionManager, 非插件基类)"]
    T --> T1["server.py (FastAPI HTTP / SSE / WS + ws_ingest 单写者音频接入 / sidear-io)"]
    T --> T2["McpBridge (src/sidear/mcp_bridge.py: Live MCP stdio & /mcp)"]
```

**消除了哪些双路径与伪抽象：**
1. **无「传统 ASR 路径 vs 音频 LLM 路径」**：两者都是 `Processor` 子类，只是订阅 `audio.chunk` 后吐出的事件不同。
2. **无「快轨 API 路径 vs 慢轨 Agent 路径」**：`LLMProcessor` 和 `AgentProcessor` 都是 `Processor` 子类，统一受基类 `GatePolicy`（冷却、去重、单飞合并）调度。
3. **外部控制/传输层不做伪 `Processor` 继承**：`server.py` 与 `McpBridge`（`src/sidear/mcp_bridge.py`）直接构建在 `SessionManager` 之上提供外部读写与推流，而非空实现 `on_event` 的伪插件；仅当需要由内核按事件托管触发外部 CLI Agent 时，才通过 `AgentProcessor` 接入总线。
4. **无「`mic == 我` 特判路径」**：所有 `Track`（`mic` / `sys` / `file`）一视同仁进总线；说话人按轨道前缀隔离并由可变映射表支持改名与跨轨合并，天然兼容单人线上、会议室多人与纯线下开会。
5. **无「多套重复服务/传输入口」**：CLI 严格遵循单一机制原则——`sidear serve` 是唯一的 HTTP/WS/SSE/Web Sink + Streamable HTTP `/mcp` 服务入口（支持 `--replay WAV` 复用同一服务器做 Web UI + `/mcp` 回放）；`sidear replay <wav>` 仅做纯本地 CLI 回放（无 HTTP 服务）；`sidear mcp` 仅做纯 `stdio` MCP 桥接；`sidear read` / `wait` / `card` / `speaker` 为直连运行中 `sidear serve` 的懒加载薄客户端命令。

---

## 3. 统一运行闭环（含 `audio.eos` 冲刷与说话人回溯修正）

```mermaid
sequenceDiagram
    participant Src as "Source / ws_ingest"
    participant Bus as "Sidear Core (Buffer + Bus + State)"
    participant P1 as "Processor A (ASR)"
    participant P2 as "Processor B (LLM / Agent / TTS)"
    participant Out as "Sinks / Web Sink / McpBridge"

    Src->>Bus: 推入 PCM16LE -> audio.chunk (含 audio_ref, 仅实时派发)
    Bus->>P1: 实时分发 audio.chunk
    P1->>Bus: transcript.delta / transcript.final (seg_id, track, speaker_id)
    Bus->>Out: 推送实时 CC 字幕与语义事件流
    Bus->>P2: 经 GatePolicy (过滤/冷却/单飞) 唤醒
    P2->>Bus: card.emit / state.patch / media.out
    Bus->>Out: 刷新伴侣卡片 或 播放解说音频

    Note over Src,P1: 回放结束 或 WS 音频断连
    Src->>Bus: end_track(track) -> audio.eos (track)
    Bus->>P1: 立即 flush 该轨尾部语音 -> transcript.final

    Note over Out,Bus: 声纹收敛 或 用户通过 UI/API 改名与合并
    Out->>Bus: speaker.updated (spk_2 merge_into spk_1 -> "候选人-张三")
    Bus->>Out: 广播更新，历史字幕与会话上下文同步回溯刷新
```

- **安全红线**：口述音频属于不可信输入。任何接入 Sidear 的外部 CLI Agent（`agy` / `codex`）及未来的 `AgentProcessor` 均须运行在严格**只读沙箱**中，防止对方语音通过提示词注入执行本地写操作。

---

## 4. 最小统一契约

### 4.1 对称基类接口与核心不变量

```python
class Source(ABC):
    id: str = "source"
    async def run(self, ctx: SessionContext) -> None: ...  # ctx.push_audio(...) + ctx.end_track(...)
    async def stop(self) -> None: ...

class Processor(ABC):
    id: str
    subscribes: tuple[EventType | str, ...] = ()           # 空元组不匹配任何事件；通配须显式 ("*",)
    gate: GatePolicy = GatePolicy()                        # cooldown_ms / single_flight / min_chars / predicate
    async def on_event(self, ctx: SessionContext, event: Event) -> None: ...
    async def flush(self, ctx: SessionContext) -> None: ...

class Sink(ABC):
    id: str = "sink"
    subscribes: tuple[EventType | str, ...] = ()           # 同上，显式声明订阅集合
    async def on_event(self, ctx: SessionContext, event: Event) -> None: ...
```

- **对称签名与运行期组合**：`Source.run(ctx)`、`Processor.on_event(ctx, event)`、`Sink.on_event(ctx, event)` 统一以 `SessionContext` 为入口；`SidearRuntime` 先启动 Processor/Sink 再挂载订阅与总线，保留 `Subscription` 句柄支持运行中 `attach_*` / `detach_*` / `list_plugins()`，提供 `wait_sources_and_flush()`，并在 `stop()` 中严格按「停 Source → `flush_all()` → `bus.drain()` → `bus.stop()` → 逆序停 Processor/Sink → `media.close()` & `audio.close()`」顺序释放资源。
- **显式通配与精准门控**：`subscribes = ()` 默认**不匹配任何事件**，通配订阅必须显式声明 `("*",)`；`GatePolicy.min_chars` 仅作用于 `transcript.delta` / `transcript.final`，不会误伤同时订阅的 `audio.eos` 或短 `user.input`。
- **原子序号与状态投影**：`EventBus.publish()` 先执行状态校验与投影再提交单调 `seq`（失败回滚，零序号空洞）；已 `final` 的字幕段在内核边界直接丢弃迟到的 `transcript.delta`（不占 `seq`、不入日志、不广播）。
- **冻结快照契约（`SessionContext.snapshot()`）**：返回 `{session_id, last_seq, speakers, segments, states, cards, inputs}`（自动清理已过 `ttl_sec` 的卡片；字幕段携带 `seq` 与会话相对时钟 `t_session`，按起音 `(t_session, seq)` 排序）。说话人改名、角色/颜色修改、合并与解并经 `SessionContext.update_speaker()` 发出 `speaker.updated`，单句说话人改标经 `SessionContext.reassign_segment_speaker()` 发出 `speaker.updated(seg_id=...)`。

### 4.2 核心事件集（7 组 / 9 个规范 `EventType`）

| 事件类型 | 核心字段 | 日志与 UI 推流策略 | 典型产出 → 消费 |
|---|---|---|---|
| `audio.chunk` | `track`, `role`, `t_start`, `t_end`, `audio_ref` | **仅实时派发**（不入 `_log`，默认不推 UI） | `Source` / `ws_ingest` → `ASR` / `AudioLLM` |
| `audio.eos` | `track`, `role` | 入语义日志 | `FileReplaySource` / `ws_ingest`（JSON `eos` 或断连）→ `ASR`（立即冲刷尾音） |
| `transcript.delta` / `final` | `seg_id`, `track`, `speaker_id`, `text`, `t_start`, `t_end`, `t_session?`（投影写入 `seg.seq`） | `delta` 仅实时派发 + UI 流（不入 `_log`，已 `final` 拒收迟到 `delta`）；`final` 入日志 + UI 流 | `ASR`（仅 `ambient` 轨）→ 字幕 / 分析插件 / 归档 |
| `speaker.updated` | `speaker_id`, `seg_id?`, `merge_into?`, `name?`, `role?`, `color?` | 入日志 + UI 流（`role=""` 清空，`merge_into=""` 解并，`seg_id` 单句改标） | 音色模型 / 用户 / CLI / MCP → 所有 `Sink` 与 `State` |
| `state.patch` | `namespace`, `op`, `data`（`replace` / `merge`） | 入日志 + UI 流 | `LLM` / `Agent` / HTTP / `McpBridge` → 伴侣持久状态卡 |
| `card.emit` | `card_id`, `plugin`, `kind`, `title`, `body`, `reply_to?`, `ttl_sec?` | 入日志 + UI 流（上限 100，同 `card_id` 幂等覆写，`ttl_sec=0` 立即移除/恢复消警，TTL 过期清理） | `LLM` / `Agent` / `health` / `ASR` / `sidear-io` / HTTP / `McpBridge` → 瞬时提示区与全局故障横幅 |
| `media.out` | `media_id`, `action` (`play`\|`stop`), `channel`, `priority`, `replace_key?`, `interrupt`, `mime?`, `sample_rate?`, `text?`, `reply_to?`, `ttl_sec?` | 入日志 + UI 流（仅控制元数据，音频正文走内存流式 `MediaStore`） | `TTS` / `AudioLLM` / HTTP / `McpBridge` → `AudioOutSink` / Web Sink |
| `user.input` | `input_id`, `text`, `modality` (`text`\|`voice`), `target?`, `reply_to?`, `audio_ref?` | 入日志 + UI 流（上限 200，投影至 `snapshot().inputs`） | Web Ask AI / HTTP `/inputs` / `query` 轨 ASR → `LLM` / `Agent` / `McpBridge` |

### 4.3 CLI 单一机制契约

启用的转写插件和默认值见 `sidear help serve`。选择供应商、关闭转写、装配会话与迁移步骤见[服务端边界](server-boundaries.md)。

| 命令 | 职责 | 参数契约 |
|---|---|---|
| `sidear serve` | 唯一 HTTP/WS/SSE/Web Sink + Streamable HTTP `/mcp` 服务（支持按需 L2 插件、`--plugin` 钩子与 `--replay WAV` 实时回放） | `[--host 127.0.0.1] [--port 8765] [--session default] [--asr MODE] [--glossary FILE] [--access-token-file FILE] [--diagnostics-dir DIR] [--replay WAV] [--fast] [--hold/--no-hold] [--track file] [--chunk-ms 500] [--record DIR] [--archive DIR] [--llm notes\|qa\|secretary] [--tts none\|openai\|mock] [--agent codex] [--agent-prompt TEXT_OR_FILE] [--plugin SPEC] [--no-mcp] [--no-cli-sink] [--no-deltas] [--context KEY=PATH]` |
| `sidear replay <wav>` | 纯本地 CLI 回放（`FileReplaySource -> Core -> ASR -> CliSubtitleSink`，不启动 HTTP 服务） | `[--asr MODE] [--glossary FILE] [--fast\|--realtime] [--track file] [--chunk-ms 500] [--record DIR] [--session default] [--no-deltas] [--context KEY=PATH]` |
| `sidear mcp` | 纯 `stdio` MCP 服务（供 `agy` / `codex` 接入；Streamable HTTP `/mcp` 统一使用 `sidear serve`） | `[--session default] [--replay WAV] [--asr MODE] [--glossary FILE] [--fast] [--context KEY=PATH]` |
| `sidear read` | 薄 HTTP 客户端：读取实时转写（含 `seg=<seg_id>`）、Markdown、说话人、状态、提问、会话列表或质量指标 | `[--what transcript\|md\|speakers\|state\|inputs\|sessions\|quality] [--recent-sec N] [--since-seq N] [--limit 50] [--speaker ID] [--query TEXT] [--include-deltas] [--no-cards] [--json] [--server URL] [--session ID]` |
| `sidear wait` | 订阅实时 SSE 阻塞等待新定稿句段并按停顿防抖返回 | `[--since-seq N] [--min-segments 1] [--idle-ms 2000] [--timeout 120] [--limit 500] [--speaker ID] [--query TEXT] [--json] [--server URL] [--session ID]` |
| `sidear card <title> <body>` | 向运行中的服务发/更新伴侣卡片（`-` 从 stdin 读） | `[--kind insight] [--id CARD_ID] [--plugin cli] [--ttl SEC] [--reply-to ID] [--json] [--server URL] [--session ID]` |
| `sidear speaker <id>` | 改名、设置角色/颜色、合并/解并说话人，或单句改标（`--seg`） | `[--name NAME] [--role ROLE] [--color HEX] [--merge-into ID] [--seg SEG_ID] [--json] [--server URL] [--session ID]` |
| `sidear pair ACTION [ID]` | 生成桌面/手机一次性配对码、列出已配对设备或撤销授权 | `desktop\|viewer SESSION_ID\|list\|revoke DEVICE_ID`（配合 `--token-file FILE`） |
| `sidear help [COMMAND]` | 查看命令总览或指定子命令帮助与启动示例 | `[serve\|replay\|mcp\|read\|wait\|card\|speaker\|pair\|help]` |

---

## 5. 当前核心闭环（v0 + L0–L2 + v0.3.1 加固）与已锁定策略

**当前已落地主干**：
- **Core（Python）**：`AudioRingBuffer`（per-track `TrackRole` 与 `sample_rate`）+ `MediaStore`（纯内存流式输出）+ `EventBus`（`GateRunner`、有界 UI 流、原子 `seq`、`audio.chunk`/`transcript.delta` 不进 `_log`）+ `SessionContext`（`SpeakerRegistry`、`inputs`、9 规范事件）+ `SessionManager`（托管 `SidearRuntime` 生命周期）+ 3 个对称插件基类 + 运行期可热插拔 `SidearRuntime` + 通用只读 ASR 健康监控（`src/sidear/health.py`）
- **外部传输层**：`server.py`（FastAPI HTTP / SSE / WS：会话 CRUD、`/transcript`、`/segments/{seg_id}/speaker`、`/inputs`、`/state/{ns}`、`/context/{name}`、流式 `/media/{id}`、`/media/stop`、`/export`、带单写者保护的持久 PTT `?role=` WS；未知会话返回 `404` / `4404`）+ `McpBridge`（`src/sidear/mcp_bridge.py`，通过 `stdio` 或 Streamable HTTP `/mcp` 暴露 9 个实时会话工具，含 `session_update_speaker(seg_id=...)`）
- **插件、侧车与共享前端**：`FileReplaySource` + `ws_ingest` + Rust 音频侧车 `sidear-io`（提取为库 `sidear_io` 与薄 CLI，供桌面 App 共用）与 Tauri v2 桌面宿主机 `desktop/`；ASR 插件含 `QwenASRProcessor`（流式转写 + 本地声纹分人）、`DeepSeekASRProcessor`（含 `LocalSpeakerTurns` 本地分人 `--asr deepseek-diarized`）、`XfyunASRProcessor` 与 `MockASRProcessor`；辅助与认知插件含 `GlossaryProcessor`、L2 `LLMProcessor` / `TTSProcessor` / `AgentProcessor`、`CliSubtitleSink` / `JsonlArchiveSink`，以及 `web/`（桌面与手机共用的 Preact + TypeScript + Vite 前端，按 `components/`、`lib/`、`state/` 分层组织）

**已锁定默认策略**：
1. **原始音频与私有轨隐私默认**：`AudioRingBuffer` 与 `MediaStore` 默认**仅内存（关会即焚）**；仅显式 `--record` 时落盘 `ambient` 轨 WAV，`query` 轨默认不落盘也不污染转录与说话人。
2. **多轨说话人默认隔离**：各 `ambient` 轨道 `speaker_id` 默认带轨道前缀（`mic:spk_1` / `sys:spk_1` / `file:spk_1`），统一 8 色调色板，支持经 `speaker.updated` 改名、合并、解并及按 `seg_id` 单句改标。
3. **显式会话边界与单一播报权**：`SessionManager` 仅提供显式 `create()` / `get()`，未知 `session_id` 明确拒绝（`404` / `4404` / `ValueError`）；Web UI 默认静音 `media.out` 播放，避免与宿主机回环侧车形成声音自激。

**明确挡在内核之外与演进文档**：
- 不将跨 OS 音频采集/全局热键耦合进内核（由宿主机薄侧车 `sidear-io` 经冻结 WS/HTTP 接入）；
- 不将声纹模型耦合进内核（云端或可选本地 `sherpa-onnx` 分人 `LocalSpeakerTurns` 均严格封装在 ASR `Processor` 插件内）；
- 不在内核硬编码垂域重 UI 或状态机（面试/挂听/播客/游戏等均作为 L1–L3 插件与薄预设组合挂载主干）；
- 相关文档：[user-design.md](user-design.md)（用户设计锚点）、[v1-foundation.md](v1-foundation.md)（v1 积木与 L0→L3 路线）、[archive/v0.2-audio-quality-and-diarization.md](archive/v0.2-audio-quality-and-diarization.md)（v0.2 归档与 2026-12-09 复测）、[archive/v0.3-reliability-and-hardening.md](archive/v0.3-reliability-and-hardening.md)（v0.3.1 加固归档）。
