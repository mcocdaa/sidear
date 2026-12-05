# Sidear — 根架构设计稿（单路径 · 插件化）

> **一句话定位**：**Sidear（耳朵的 Sidecar）** 是一个本地优先、可平滑切换远端的**实时音频-语义流内核**。
> **核心铁律：内核零双路径、零伪继承。** 系统由三层清晰构成：**Core 流内核**（`AudioRingBuffer` + `EventBus` + `SessionContext` / `SpeakerRegistry` / `SessionManager` + `SidearRuntime`）、**外部传输层**（`server.py` HTTP/SSE/WS 与 `mcp_bridge.py` Live MCP，基于 `SessionManager`），以及 **3 个纯插件基类**（`Source` / `Processor` / `Sink`）。

---

## 1. 唯一主干：单路径流架构

```mermaid
flowchart LR
    SRC["Source 插件群 (WAV 回放 / WS 音频 / 实时采集)"] -->|"PCM16LE 16kHz + audio.eos"| CORE

    subgraph CORE["Sidear Core (Python)"]
        BUF["AudioRingBuffer (默认纯内存, audio_ref 寻址)"]
        BUS["EventBus (6 组核心事件 + GatePolicy)"]
        STATE["SessionContext / SessionManager (SpeakerRegistry + State + Cards)"]
    end

    CORE <-->|"显式订阅 + Gate + 回写"| PROC["Processor 插件群 (ASR / LLM / Agent / TTS / Audio-LLM)"]
    CORE -->|"进程内只读订阅"| SINK["Sink 插件群 (CLI 字幕 / 音频播报 / 归档)"]
    CORE <-->|"SessionManager 读写 / 只读推流"| TRANS["外部传输层 (server.py HTTP/SSE/WS & McpBridge Live MCP)"]
    TRANS -->|"WS / SSE (不含 audio.chunk)"| WEB["Web Sink (Preact + TS 瘦前端, <1k LOC)"]
    TRANS <-->|"stdio / Streamable HTTP /mcp"| AGENT["外部 MCP 客户端 (agy / codex)"]
```

- **纯本地 = C/S 特例**：客户端默认连 `127.0.0.1:8765`，换成远端地址即切换跨 OS 桌面端+服务端模式，内核代码零分叉。
- **音频不进 JSON 总线，且 `audio.chunk` 仅作实时派发**：高频 16 kHz 单声道 PCM16LE 留在 `AudioRingBuffer`，总线上仅流转带 `audio_ref` 指针的事件；同时 `audio.chunk` **不进入语义历史 `_log`**、默认**不推送至 UI WS/SSE 流**（`subscribe_stream` 默认 `include_audio=False`，有界队列 `max_queue=512`），确保长会议绝不驱逐字幕/卡片或洪泛前端。
- **v0 严格会话查表**：HTTP/SSE 访问未注册 `session_id` 直接返回 `404`，WebSocket（`/events` 与 `/audio/{track}`）以 close code `4404` 关闭，`McpBridge` 抛出 `ValueError`，绝不静默创建无处理器的“空死会话”。

---

## 2. 3 个纯插件基类 + 外部传输层（零双路径、零伪继承）

```mermaid
flowchart TD
    S["基类: Source (输入源)"]
    S --> S1["FileReplaySource (本地 WAV 回放 + audio.eos)"]
    S --> S2["LiveCaptureSource (路线图: Mic / System 进程采集)"]

    P["基类: Processor (统一 Gate: 过滤/冷却/单飞)"]
    P --> P1["ASRProcessor (DeepSeekASR / MockASR: 订阅 audio.chunk + audio.eos -> 字幕)"]
    P --> P2["AudioLLMProcessor (路线图: 订阅 audio -> 直出卡片/解说)"]
    P --> P3["LLMProcessor (路线图: 订阅字幕 -> BYO Fast API: 术语/摘要/解说词)"]
    P --> P4["AgentProcessor (路线图: 订阅字幕 -> 托管 agy / codex 只读沙箱)"]
    P --> P5["TTSProcessor (路线图: 订阅解说词 -> 吐 media.out 音频)"]

    K["基类: Sink (进程内只读消费与呈现)"]
    K --> K1["CliSubtitleSink (终端 ANSI 实时字幕)"]
    K --> K2["AudioOutSink (路线图: 独立音轨播报)"]
    K --> K3["ArchiveSink (路线图: 会后导出 Markdown / MeetFlow)"]

    T["外部传输层 (基于 SessionManager, 非插件基类)"]
    T --> T1["server.py (FastAPI HTTP / SSE / WS + ws_ingest 二进制音频接入)"]
    T --> T2["McpBridge (src/sidear/mcp_bridge.py: Live MCP stdio & /mcp)"]
```

**消除了哪些双路径与伪抽象：**
1. **无「传统 ASR 路径 vs 音频 LLM 路径」**：两者都是 `Processor` 子类，只是订阅 `audio.chunk` 后吐出的事件不同。
2. **无「快轨 API 路径 vs 慢轨 Agent 路径」**：`LLMProcessor` 和 `AgentProcessor` 都是 `Processor` 子类，统一受基类 `GatePolicy`（冷却、去重、单飞合并）调度。
3. **外部控制/传输层不做伪 `Processor` 继承**：`server.py` 与 `McpBridge`（`src/sidear/mcp_bridge.py`）直接构建在 `SessionManager` 之上提供外部读写与推流，而非空实现 `on_event` 的伪插件；仅当需要由内核按事件托管触发外部 CLI Agent 时，才通过 `AgentProcessor` 接入总线。
4. **无「`mic == 我` 特判路径」**：所有 `Track`（`mic` / `sys` / `file`）一视同仁进总线；说话人按轨道前缀隔离并由可变映射表支持改名与跨轨合并，天然兼容单人线上、会议室多人与纯线下开会。
5. **无「多套重复服务/传输入口」**：CLI 严格遵循单一机制原则——`sidear serve` 是唯一的 HTTP/WS/SSE/Web Sink + Streamable HTTP `/mcp` 服务入口（支持 `--replay WAV` 复用同一服务器做 Web UI + `/mcp` 回放）；`sidear replay <wav>` 仅做纯本地 CLI 回放（无 HTTP 服务）；`sidear mcp` 仅做纯 `stdio` MCP 桥接。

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

- **对称签名**：`Source.run(ctx)`、`Processor.on_event(ctx, event)`、`Sink.on_event(ctx, event)` 统一以 `SessionContext` 为入口；`SidearRuntime` 提供 `wait_sources_and_flush()`，并在 `stop()` 中严格按「停 Source → `flush_all()` → `bus.drain()` → `bus.stop()` → 逆序停 Processor/Sink → `audio.close()`」顺序释放资源。
- **显式通配**：`subscribes = ()` 默认**不匹配任何事件**，避免插件静默消费全总线；通配订阅必须显式声明 `("*",)`。
- **原子序号与状态投影**：`EventBus.publish()` 先执行状态校验与投影再提交单调 `seq`（失败回滚，零序号空洞）；已 `final` 的字幕段在内核边界直接丢弃迟到的 `transcript.delta`（不占 `seq`、不入日志、不广播）。
- **冻结快照契约（`SessionContext.snapshot()`）**：返回 `{session_id, last_seq, speakers, segments, states, cards}`（自动清理已过 `ttl_sec` 的卡片）。说话人改名、角色/颜色修改、合并与解并统一经 `SessionContext.update_speaker()` 发出 `speaker.updated`。

### 4.2 核心事件集（6 组 / 8 个规范 `EventType`）

| 事件类型 | 核心字段 | 日志与 UI 推流策略 | 典型产出 → 消费 |
|---|---|---|---|
| `audio.chunk` | `track`, `t_start`, `t_end`, `audio_ref` | **仅实时派发**（不入 `_log`，默认不推 UI） | `Source` / `ws_ingest` → `ASR` / `AudioLLM` |
| `audio.eos` | `track` | 入语义日志 | `FileReplaySource` / `ws_ingest` 断连 → `ASR`（立即冲刷尾音） |
| `transcript.delta` / `final` | `seg_id`, `track`, `speaker_id`, `text`, `t_start`, `t_end` | 入日志 + UI 流（已 `final` 拒收迟到 `delta`） | `ASR` → 字幕 / 分析插件 / 归档 |
| `speaker.updated` | `speaker_id`, `merge_into?`, `name?`, `role?`, `color?` | 入日志 + UI 流（`role=""` 清空，`merge_into=""` 解并） | 音色模型 / 用户 → 所有 `Sink` 与 `State` |
| `state.patch` | `namespace`, `op`, `data`（`replace` / `merge`） | 入日志 + UI 流 | `LLM` / `Agent` / `McpBridge` → 伴侣持久状态卡 |
| `card.emit` | `card_id`, `plugin`, `kind`, `title`, `body`, `ttl_sec?` | 入日志 + UI 流（上限 100，TTL 过期清理） | `LLM` / `Agent` / `McpBridge` → 瞬时提示区 |
| `media.out` | `mime`, `audio_ref`, `channel` | 入日志 + UI 流 | `TTS` / `AudioLLM` → `AudioOutSink` |

### 4.3 CLI 单一机制契约

| 命令 | 职责 | 参数契约 |
|---|---|---|
| `sidear serve` | 唯一 HTTP/WS/SSE/Web Sink + Streamable HTTP `/mcp` 服务（支持 `--replay WAV` 复用同一服务做 Web UI + `/mcp` 回放） | `[--host 127.0.0.1] [--port 8765] [--session default] [--asr auto\|deepseek\|mock\|none] [--replay WAV] [--fast] [--hold/--no-hold] [--track file] [--chunk-ms 500] [--record DIR] [--no-mcp] [--no-cli-sink] [--no-deltas] [--context KEY=PATH]` |
| `sidear replay <wav>` | 纯本地 CLI 回放（`FileReplaySource -> Core -> ASR -> CliSubtitleSink`，不启动 HTTP 服务） | `[--asr deepseek\|mock] [--fast\|--realtime] [--track file] [--chunk-ms 500] [--record DIR] [--session default] [--no-deltas] [--context KEY=PATH]` |
| `sidear mcp` | 纯 `stdio` MCP 服务（供 `agy` / `codex` 接入；Streamable HTTP `/mcp` 统一使用 `sidear serve`） | `[--session default] [--replay WAV] [--asr deepseek\|mock] [--fast] [--context KEY=PATH]` |

---

## 5. v0 最小闭环与已锁定策略

**v0 范围（干净、可冻结的端到端主干）**：
- **Core（Python）**：`AudioRingBuffer` + `EventBus`（`GateRunner`、有界 UI 流、原子 `seq`）+ `SessionContext`（`SpeakerRegistry`、`SessionManager`）+ 3 个对称插件基类 + `SidearRuntime`
- **外部传输层**：`server.py`（FastAPI HTTP / SSE / WS，未知会话返回 `404` / `4404`）+ `McpBridge`（`src/sidear/mcp_bridge.py`，通过 `stdio` 或 Streamable HTTP `/mcp` 向 `agy` / `codex` 暴露 6 个实时会话工具）
- **最小插件与瘦前端**：`FileReplaySource` + `ws_ingest`、`DeepSeekASRProcessor` / `MockASRProcessor`、`CliSubtitleSink`，以及 `web/`（**Preact + TypeScript + Vite 瘦 Web Sink，<1,000 LOC**，消费冻结的 HTTP/WS/SSE 契约）

**已锁定默认策略**：
1. **原始音频隐私默认**：`AudioRingBuffer` 默认**仅内存环缓（关会即焚）**，仅在显式开启 `--record` / `record_dir` 时落盘按轨 WAV。
2. **多轨说话人默认隔离**：各轨道 `speaker_id` 默认带轨道前缀（`mic:spk_1` / `sys:spk_1` / `file:spk_1`），统一 8 色调色板，支持经 `speaker.updated` 改名、合并与解并。
3. **v0 显式会话边界**：`SessionManager` 仅提供显式 `create()` / `get()`；外部 HTTP/WS/MCP 访问未知 `session_id` 明确拒绝（`404` / `4404` / `ValueError`）。

**v0 明确不做（防膨胀边界）**：
- 不做桌面 Tauri 透明悬浮壳与跨 OS 进程级音频采集；
- 不做自研本地声纹聚类模型（说话人区分由上游模型提供）；
- 不做内置垂域重 UI 插件（面试/术语/解说等均作为 v0 之后的独立插件挂载主干）。
