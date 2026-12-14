# Sidear App 首版接口

桌面管理本机设备、采音和回声消除。Web 与桌面共用会话界面。服务管理会话、转写、分人、归档和诊断。只在用户确认本场允许保存问题音频后发送 `diagnostics: true`，默认关闭。

## 开始和结束

| 操作 | 请求 | 返回与客户端行为 |
| --- | --- | --- |
| 检查服务 | `GET /api/health` | `status` 和 `version`。使用 `GET /api/capabilities` 读取布尔值 `pairing` 和 `diagnostics`。 |
| 新建一场 | `POST /api/sessions`，示例 `{"session_id":"call-7ce4852d","diagnostics":false}` | 201 返回 `{"session_id":"call-7ce4852d"}`。客户端每次开始生成一个新 UUID，重试复用同一 ID。请求体或 `session_id` 缺失、为空或格式不合法时返回 422，不创建会话。409 时核对快照，禁止自动接管其他会话。 |
| 读快照 | `GET /api/sessions/{id}/snapshot` | 现有字段加 `asr_mode` 和 `status`（`running`、`finishing`、`finished`）。只在 running 且转写模式符合预期时采音。 |
| 接收字幕 | `WS /ws/sessions/{id}/events?since_seq={last_seq}` | 保留原事件。重连先重新取快照，按 `seg_id` 更新，按 `(t_session, seq)` 排序。 |
| 上传两轨 | `WS /ws/sessions/{id}/audio/{track}?sample_rate=48000` | `mic`、`sys` 各一个连接，二进制单声道 PCM16LE，采样率必须与实际上传一致。私有提问用另一轨并传 `role=query`。 |
| 质量状态 | `GET /api/sessions/{id}/quality` | `{"diagnostics":false,"tracks":{},"markers":[]}`。可每 2 秒读取。各轨含 `last_audio_age_sec`、`last_final_age_sec`、`finals`、`speakers`、`unresolved`、`failures`（DeepSeek 最终失败次数）和 `stalled`（连续有声音但 30 秒无定稿，同轨恢复定稿后清除）。无数据的时间为 null。 |
| 标记异常 | `POST /api/sessions/{id}/markers`，传 `{}` 或 `{"seg_id":"sys_1"}` | 202 返回 `marker_id`、`reason`、`status`。轮询 quality 观察 pending → saved / failed。409 表示未开启、会话已结束或无可用音频，410 表示音频过期，429 表示超限。 |
| 结束 | 两轨各发送文本 `{"type":"eos"}`，客户端主动关闭两条音频连接并等待关闭完成，再 `POST /api/sessions/{id}/finish` | EOS 本身不会关闭长连接。结束请求可重试。等服务器处理最后一句，返回最终快照。正常结束时，字幕 WS 以 1000 关闭，SSE 到达 EOF。取一次快照，确认 `status=finished` 后停止重连。 |
| 释放 | `DELETE /api/sessions/{id}` | 确认无需再看或导出后释放内存，已落盘的归档保留。 |

所有 HTTP 会话快照都包含 `status`、`asr_mode`、`permissions` 与 `capabilities`，包括由嵌入方注册的会话。已注册并开放写入的会话为 `running`，没有转写器时模式为 `none`，只在客户端核对模式后启动采集。

快照中的 `permissions` 分别用 `edit_speakers`、`send_input` 和 `flag_anomaly` 控制可用操作。只读手机的 `viewer_role` 为 `viewer`。只有本场开启诊断且调用者可以标记时，快照才返回 `capabilities.diagnostics=true` 和 `capabilities.diagnostics_path="/markers"`。该路径相对于 `/api/sessions/{id}`。服务支持诊断不代表本场已开启。

DeepSeek 定稿请求最终失败时，桌面会收到 `alert-asr-gap-{track}` 提示卡。事件的 `asr_gap` 含轨内起止秒数 `t_start`、`t_end` 及会话内起点 `t_session`。质量统计的 `failures` 按丢失的定稿段计数。临时预览、按键提问和成功重试不计入。标记中的 `trigger_track` 指触发标记的音轨，手动标记当前时刻时为空。

## 配对

本机未配置配对时仍可直接使用。启用配对后，桌面原生进程在 HTTP 和 WebSocket 握手中携带 `Authorization: Bearer <token>`。实时事件也要通过已授权的连接订阅，再由原生进程传给页面。不要将凭据写入 URL、前端日志或永久网页存储。

1. 管理端通过 `POST /api/invites` 生成桌面配对码。已授权桌面通过 `POST /api/sessions/{id}/invites` 生成只读手机配对码。返回 `code`、`expires_in`，两分钟内一次有效。
2. 手机链接把码放在 URL 片段 `#pair=...`，页面读取后立即清除片段。同源 `POST /api/pair` 传 `{"code":"..."}`，返回 `role`、`session_id`、`token`、`device_id`。桌面只在原生层保存绑定服务来源的凭据，当前使用[本机配置文件](../desktop/README.md#config-path)。手机使用服务设的 HttpOnly Cookie，链接配对和手输配对成功后都将会话 ID 写入 `?session=`，刷新时恢复本场。
3. 手机只读本场的 snapshot、transcript 和 events。不得请求列表、音频、提问、卡片、导出或写接口。401 重新配对，403 提示无权访问。管理端用 `GET /api/devices` 查看已配对设备的 `device_id`、`role` 和 `session_id`，用 `DELETE /api/devices/{device_id}` 撤销授权。命令行用法见 `sidear help pair`。

浏览器通过链接或手动输入配对成功后，使用兑换响应中的 `session_id` 更新当前地址的 `session` 查询参数。只保留非敏感参数并清除配对片段。刷新时按该 ID 获取快照，授权仍由 Cookie 决定。访问其他会话包括 `default` 会返回 403。验收时分别测试两种入口，刷新一次后应继续收到本场的下一句字幕。

远程部署通过 HTTPS / WSS 同源反向代理。第一版配对状态保存在服务内存，重启需重新配对。服务端不会把诊断音频传给手机。参见 [Docker 部署与联调](../deploy/README.md)。
