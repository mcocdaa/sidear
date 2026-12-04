# Sidear — 根架构设计稿（单路径 · 插件化）

> **一句话定位**：**Sidear（耳朵的 Sidecar）** 是一个本地/可远端的**实时音频-语义流内核**。
> **核心铁律：内核零双路径。** 所有差异（本地/远端、录音/回放、传统 ASR/原生音频 LLM、轻量 API/通用 Agent、字幕/解说音频/归档）全部收口为 **3 个基类的插件子类**。

---

## 1. 唯一主干：单路径流架构

```mermaid
flowchart LR
    SRC["Source 插件群 音频/回放输入"] -->|"PCM 流"| CORE

    subgraph CORE["Sidear Core 唯一流内核 Python"]
        BUF["Audio RingBuffer 按 audio_ref 寻址"]
        BUS["Event Bus 唯一事件流"]
        STATE["Session State 说话人表 + 状态卡片"]
    end

    CORE <-->|"统一订阅 + Gate + 回写"| PROC["Processor 插件群 所有感知/分析/Agent/TTS"]
    CORE -->|"统一只读推流 WS/SSE"| SINK["Sink 插件群 字幕/HUD/音频播报/归档"]
```

- **纯本地 = C/S 特例**：`Source` / `Sink` 默认连 `ws://127.0.0.1`，换成远端服务器地址即变为跨 OS 桌面端+服务端模式，内核代码零分叉。
- **音频不进 JSON 总线**：高频 PCM 进 `Audio RingBuffer`，总线上只流转带 `audio_ref` 指针的轻量事件，所以**传统 ASR 和未来原生音频 LLM 走的是完全同一条总线**。

---

## 2. 消除所有双路径：3 个基类统管一切扩展

```mermaid
flowchart TD
    S["基类: Source (输入源)"]
    S --> S1["LiveCaptureSource (Mic / System 进程采集)"]
    S --> S2["FileReplaySource (本地 WAV 离线回放)"]

    P["基类: Processor (自带统一 Gate: 过滤/冷却/单飞)"]
    P --> P1["ASRProcessor (订阅 audio -> 吐字幕 + 音色说话人)"]
    P --> P2["AudioLLMProcessor (未来: 订阅 audio -> 直出卡片/解说)"]
    P --> P3["LLMProcessor (订阅字幕 -> BYO Fast API: 术语/摘要/解说词)"]
    P --> P4["AgentProcessor (订阅字幕 -> 桥接 agy / codex 只读沙箱)"]
    P --> P5["TTSProcessor (订阅解说词 -> 吐 media.out 音频)"]
    P --> P6["McpBridgeProcessor (把当前 Session 暴露给终端手开的 agy/codex 读写)"]

    K["基类: Sink (纯只读消费与呈现)"]
    K --> K1["SubtitleSink (无障碍 CC 字幕条)"]
    K --> K2["HudSink (伴侣多卡片面板)"]
    K --> K3["AudioOutSink (独立音轨播报 足球解说)"]
    K --> K4["ArchiveSink (会后推给 MeetFlow / Markdown)"]
```

**看看消除了哪些双路径：**
1. **无「传统 ASR 路径 vs 音频 LLM 路径」**：两者都是 `Processor` 子类，只是订阅 `audio.chunk` 后吐出的事件不同。
2. **无「快轨 API 路径 vs 慢轨 Agent 路径」**：`LLMProcessor` 和 `AgentProcessor` 都是 `Processor` 子类，统一受基类 `Gate`（冷却、去重、单飞合并）调度。
3. **无「进程内插件 vs 进程外插件两套内核机制」**：内核只认 `Processor` 抽象；外部 `agy`/`codex` 或远端服务统一包成一个 `Processor` 适配器子类即可。
4. **无「`mic == 我` 特判路径」**：所有 `Track`（`mic` / `system`）一视同仁进总线；说话人统一由模型按音色区分并维护可变映射表，天然兼容单人线上、会议室多人、纯线下开会。

---

## 3. 统一运行闭环（含说话人回溯修正）

```mermaid
sequenceDiagram
    participant Src as "Source (采集/回放)"
    participant Bus as "Sidear Core (Bus + State)"
    participant P1 as "Processor A (ASR+音色)"
    participant P2 as "Processor B (术语/Agent/TTS)"
    participant Snk as "Sink (CC字幕/HUD/解说播放)"

    Src->>Bus: 推入音频流 -> 触发 audio.chunk (含 audio_ref)
    Bus->>P1: 分发 audio.chunk
    P1->>Bus: transcript.final (seg#12, track, speaker=spk_1)
    Bus->>Snk: 实时渲染 CC 字幕
    Bus->>P2: 经基类 Gate (去重/冷却/单飞) 后唤醒
    P2->>Bus: card.emit / state.patch / media.out
    Bus->>Snk: 刷新卡片 或 播放解说音频

    Note over P1,Bus: 模型声纹收敛 或 用户改名
    P1->>Bus: speaker.updated (spk_2 合并至 spk_1 -> "候选人-张三")
    Bus->>Snk: 广播更新，历史字幕与上下文同步刷新
```

- **安全红线**：`AgentProcessor` 内部启动 `agy`/`codex` 时强制只读沙箱，防止对方口述内容触发提示词注入执行本地写操作。

---

## 4. 最小统一契约

### 4.1 基类接口（极简 Python 抽象）

```python
class Source(ABC):
    async def run(self, emit_audio) -> None: ...

class Processor(ABC):
    id: str
    subscribes: tuple[str, ...]      # 如 ("audio.chunk",) 或 ("transcript.final",)
    gate: GatePolicy                 # 统一内置：cooldown_ms / single_flight / filter
    async def on_event(self, ctx: SessionContext, event: Event) -> None: ...

class Sink(ABC):
    subscribes: tuple[str, ...]
    async def on_event(self, ctx: SessionContext, event: Event) -> None: ...
```

### 4.2 核心事件集（Bus 上只认这 6 组）

| 事件类型 | 核心字段 | 典型产出 → 消费 |
|---|---|---|
| `audio.chunk` | `track`, `t_start`, `t_end`, `audio_ref` | `AudioBuffer` → `ASR` / `AudioLLM` |
| `transcript.delta` / `final` | `seg_id`, `track`, `speaker_id`, `text` | `ASR` → `CC字幕` / 分析插件 / 归档 |
| `speaker.updated` | `speaker_id`, `merge_into?`, `name?`, `role?` | 音色模型 / 用户 → 所有 `Sink` 与 `State` |
| `state.patch` | `namespace`, `op`, `data`（画像/Rubric/纪要） | `LLM`/`Agent` → `HUD` 持久卡片 |
| `card.emit` | `plugin`, `kind`, `title`, `body`, `ttl?` | `LLM`/`Agent` → `HUD` 瞬时提示区 |
| `media.out` | `mime`, `audio_ref`, `channel` | `TTS`/`AudioLLM` → `AudioOutSink` |

---

## 5. v0 最小闭环与已锁定策略

**v0 范围（最短端到端闭环）**：
- `Core`（Python）：`Audio RingBuffer` + `Event Bus` + `SessionContext`（含 `Speaker` 映射）+ 3 个基类（`Source` / `Processor` / `Sink`）
- 最小插件各 1 个：`FileReplaySource` + 1 个 `ASRProcessor`（带模型音色区分）+ `SubtitleSink`（极简实时 CC 字幕）+ `McpBridgeProcessor`（供 `agy`/`codex` 实时读写）

**已锁定默认策略**：
1. **原始音频隐私默认**：`Audio RingBuffer` 默认**仅内存环缓（关会即焚）**，显式开启录制参数时才落盘供复盘/重跑。
2. **多轨说话人默认隔离**：各轨道 `speaker_id` 默认带轨道前缀（`mic:spk_1` / `sys:spk_1`），通过 `speaker.updated` 支持改名与跨轨合并。

**v0 明确不做（防膨胀边界）**：
- 不做桌面 Tauri 透明悬浮壳与跨 OS 进程级音频采集（先用 `FileReplaySource` + 简单本机输入跑透主干协议）；
- 不做自研本地声纹聚类模型（说话人区分由模型提供）；
- 不做内置垂域重 UI 插件（面试/术语/解说等全部作为 v0 之后的独立插件挂上主干）。
