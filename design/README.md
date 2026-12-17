# Sidear 设计文档索引与仓库结构

Sidear 严格遵守**用户设计与 AI 设计分离**原则：用户设计作为长期持久锚点独立维护，所有技术架构、协议与实现文档作为 AI 派生层服务于用户设计，已完成的历史迭代文档归档留作背景查考。

---

## 1. 设计文档分层

### 第一层：用户设计（持久锚点 · 最高优先级）

| 文档 | 定位与维护规则 |
| --- | --- |
| [user-design.md](user-design.md) | 由用户提出或拍板的产品形态、音频与稳定性体验目标、隐私安全红线、架构原则与人类界面交互基准。AI 不得静默覆盖或稀释；用户随时可要求修改，每次变更通过独立清晰的 Git 提交自动留痕。 |

### 第二层：生效 AI 派生设计（服务于用户设计，可随更优解重构替换）

| 文档 | 职责边界 |
| --- | --- |
| [architecture.md](architecture.md) | 单路径流内核（Core）、外部传输层、3 个纯插件基类、9 个规范事件与 CLI 单一机制契约 |
| [server-boundaries.md](server-boundaries.md) | 服务端扩展边界、单一装配路径（`ServeConfig` / `providers`）、插件隔离、千问流式转写与本地分人、迁移与验收规范 |
| [app-api.md](app-api.md) | 桌面端、手机端与 CLI 共用的会话生命周期、质量指标、诊断标记与可撤销配对 HTTP/WS/SSE 契约 |
| [desktop-client.md](desktop-client.md) | 客户端三层实现（`sidear-io` 库 + `desktop` Tauri v2 壳 + `web` 共享前端）、多端本机构建限制与界面实现映射 |
| [v1-foundation.md](v1-foundation.md) | v1 7 积木 × 8 场景抽象矩阵、不可妥协架构不变量、L0→L3 路线图与已核实平台约束 |

### 第三层：已完成历史迭代归档（背景与实测查考，不再作为当前规范入口）

| 文档 | 归档说明 |
| --- | --- |
| [archive/client-server-proposal.md](archive/client-server-proposal.md) | 早期多端架构提案（已落地为 [app-api.md](app-api.md)、[desktop-client.md](desktop-client.md) 与 [deploy/README.md](../deploy/README.md)） |
| [archive/v0.2-audio-quality-and-diarization.md](archive/v0.2-audio-quality-and-diarization.md) | v0.2 AEC3、讯飞流式分人、起音时间轴、薄 CLI 升级方案及 2026-12-09 双轨长测复测记录 |
| [archive/v0.3-reliability-and-hardening.md](archive/v0.3-reliability-and-hardening.md) | v0.3.1 采集恢复、设备热切换、WS 单写者、统一故障告警与前端热同步加固方案 |

---

## 2. 全仓文档与代码目录速览

### 入口与专项文档

- [README.md](../README.md) / [README_CN.md](../README_CN.md) — 双语快速开始、CLI 命令总览、架构与接口速查
- [AGENTS.md](../AGENTS.md)（`CLAUDE.md` 为其软链）— 开发者与编程 Agent 速查手册、不变量与验证命令
- [CONTRIBUTING.md](../CONTRIBUTING.md) — 贡献规范、本机构建约束与提交前检查门禁
- [SECURITY.md](../SECURITY.md) — 音频隐私模型、只读 Agent 沙箱策略、配对与漏洞报告流程
- [desktop/README.md](../desktop/README.md) — 桌面 App 开发、Windows NSIS 打包与本机配置路径
- [deploy/README.md](../deploy/README.md) — Linux Docker 服务端部署、配对命令与诊断片段留样说明
- [benchmarks/README.md](../benchmarks/README.md) — 本地音色分人回归脚本与基准对比数据

### 代码目录职责

```text
src/sidear/                  # Python 服务端、内核、插件与 CLI 单一包
  core/                      #   不变底座：models / audio_buffer / media_store / bus / session / base
  sources/                   #   Source 插件：file_replay / ws_ingest
  processors/                #   Processor 插件：ASR（qwen/deepseek/xfyun/mock + speaker_turns）、glossary、L2（context_window/llm/tts/agent）
  sinks/                     #   Sink 插件：cli_subtitle / archive
  composition.py, providers.py                              # 应用装配与供应商目录
  app_sessions.py, access.py, pairing.py, incident_store.py # 多会话编排、权限策略与可替换存储
  quality.py, diagnostics.py, health.py, streams.py         # 质量观测、诊断留样、健康监控与流生命周期
  server.py, mcp_bridge.py, client.py, cli.py               # 外部传输层（HTTP/WS/SSE、MCP）与懒加载 CLI

sidear-io/                   # Rust 采音与播放核心库（sidear_io）及薄 CLI 入口
  src/                       #   aec / config / playback / protocol / runtime + backend/{windows,linux,macos}

desktop/                     # Tauri v2 跨平台桌面宿主机（内嵌 web/dist，复用 sidear_io）
  src-tauri/src/             #   lib.rs（IPC/托盘/代际守卫）/ settings.rs（源绑定原生凭据）/ main.rs

web/                         # 桌面 App、桌面浏览器与手机共用的唯一 Preact + TS 前端
  src/
    main.tsx, styles.css, favicon.svg                       # 入口与全局样式
    components/              #   UI 组件（DesktopControls / CompanionRail / SpeakerDialog / audioSources / icons / markdown）
    lib/                     #   通信与运行时工具（client / hostBridge / audioPlayer / overlay / captionScroll）
    state/                   #   前端状态机与单测（store.ts / store.test.ts）
  scripts/check-ui.mjs       #   无 Emoji / SVG 规范静态检查

deploy/                      # Docker 镜像、Compose 编排与离线端到端冒烟脚本
benchmarks/                  # 离线本地分人回归评测
examples/                    # 可选会话术语词表示例（math-glossary.json）
tests/                       # Python 离线单元、集成与跨层契约测试（test_contracts.py）
```
