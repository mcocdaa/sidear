# Sidear 服务端

一个容器运行 Python 服务和网页。桌面端采音，服务器不需要声卡。镜像沿用 CLI 的默认转写模式，Compose 默认使用 `deepseek-diarized`，缺少密钥或模型会启动失败。下面首次联调显式使用 `mock`，不会调用付费接口。以下命令在仓库根目录运行。

## 本机部署

```bash
export SIDEAR_HOME="$HOME/.local/share/sidear"
export SIDEAR_UID="$(id -u)" SIDEAR_GID="$(id -g)"
mkdir -p "$SIDEAR_HOME/models" "$SIDEAR_HOME/data"
python3 - <<'PY'
import os, secrets
from pathlib import Path
path = Path(os.environ["SIDEAR_HOME"]) / "owner.token"
if not path.exists():
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
        f.write(secrets.token_urlsafe(32))
PY
SIDEAR_ASR=mock docker compose --env-file /dev/null -f deploy/compose.yaml up -d --build --wait
uv run --frozen sidear read --what sessions --token-file "$SIDEAR_HOME/owner.token"
```

默认只发布 `127.0.0.1:8765`。若面试脚本在用这个端口，请先设置 `export SIDEAR_PORT=8766`，并在客户端命令追加 `--server http://127.0.0.1:8766`。部署命令使用当前 shell 的变量。不要向镜像复制私人配置、录音或密钥。

真实分人需要按 [README](../README_CN.md) 准备 `models/segmentation.onnx` 和 `models/embedding.onnx`。通过部署环境提供 `DEEPSEEK_API_KEY`，再执行下方命令。分人在容器内运行，分段音频会送到 DeepSeek 转写。诊断样本不额外上传。Compose 默认未启用完整录音、文字归档、MCP 或 AI 助手。

```bash
SIDEAR_ASR=deepseek-diarized docker compose --env-file /dev/null -f deploy/compose.yaml up -d --build --wait
```

使用千问实时转写时，沿用同一组本地分人模型。通过部署环境提供 `DASHSCOPE_API_KEY`。
两路完整音频会发给千问。可选的 `QWEN_ASR_HOTWORDS` 用英文逗号分隔，也会发给千问。

```bash
SIDEAR_ASR=qwen docker compose --env-file /dev/null -f deploy/compose.yaml up -d --build --wait
```

切换会重建容器，需重新配对。开始采音前确认本场快照的 `status=running`，且 `asr_mode` 与部署时选择的模式一致。

## 接入与退出

管理凭据保留在服务主机。以下命令在容器里生成一个两分钟内有效的桌面配对码，只交给要授权的设备。

```bash
docker compose --env-file /dev/null -f deploy/compose.yaml exec sidear sidear pair desktop --token-file /run/secrets/owner
```

也可以使用服务主机上的 CLI。将 `SESSION_ID` 和 `DEVICE_ID` 替换为本场会话和要撤销的设备编号。列表只显示设备编号、角色和会话范围，包含当前未连接但仍获授权的设备。

```bash
uv run --frozen sidear help pair
uv run --frozen sidear pair viewer SESSION_ID --token-file "$SIDEAR_HOME/owner.token"
uv run --frozen sidear pair list --token-file "$SIDEAR_HOME/owner.token"
uv run --frozen sidear pair revoke DEVICE_ID --token-file "$SIDEAR_HOME/owner.token"
```

桌面与手机客户端按[接口说明](../design/app-api.md)兑换配对码。桌面凭据有主机操作权限，手机只读本场字幕。独立 `sidear-io` 命令行工具不提供交互式配对界面；桌面 App 与共享网页均已接入上述配对流程。远程使用须在同源 HTTPS / WSS 代理后部署，配置代理转发 WebSocket、信任的代理地址与协议头。不要把未启用访问控制的实例开放到公网。

结束时等待 `POST /api/sessions/{id}/finish` 返回最终快照，再按需导出并释放会话。服务重启会清空内存会话和配对，管理凭据与已保存的样本保留。停止容器用 `docker compose --env-file /dev/null -f deploy/compose.yaml down`。

## 诊断片段

只有服务配置了 `--diagnostics-dir` 且创建该场时明确传入 `"diagnostics": true` 才会保存。初始 default 会话不保存。先取得参与者同意，并说明保存位置是运行服务的主机。按键私有提问不参加诊断。

手动标记围绕所选定稿的起点或最近采样点保存前 15 秒、后 10 秒。两轨按各自采样率保存，跨轨时间按服务器接收时间估计。开场、结束或断流时只存实际可用区间。每个样本目录包含可用的 `mic.wav`、`sys.wav` 及 `incident.json`，其中包含会话 ID、触发原因、时段、已定稿原文和轨道统计。目录在 `$SIDEAR_HOME/data/incidents`。服务启动及运行中每小时清理超过 7 天的样本，停机期间不执行清理。

以下条件触发自动标记，供人工复核。每场最多 20 个样本，自动标记每分钟最多一次且最多 15 个。

- 同轨 60 秒内出现四个新编号。
- 两轨至少六个文字或数字相同，忽略大小写、空白和标点，起点相差不超过三秒。
- 同轨持续检出声音 30 秒仍无定稿。能量门限会受噪声影响。
- DeepSeek 定稿请求最终失败或超时。以丢失语音的中点定位，避免请求延迟导致留错片段。临时预览、私有提问、正常识别为空和重试成功都不触发留样。

独立运行时使用 `uv run --frozen --extra speakers sidear serve --access-token-file FILE --diagnostics-dir DIR`。不传诊断目录时，新会话即使请求录音也会被拒绝。单独的完整录音开关 `--record` 只作用于启动时的会话，后续 App 新建的会话不会继承它。
