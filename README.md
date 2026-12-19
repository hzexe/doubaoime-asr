# doubaoime-asr

豆包输入法语音识别 Python 客户端。

## 免责声明

本项目通过对安卓豆包输入法客户端通信协议分析并参考客户端代码实现，**非官方提供的 API**。

- 本项目仅供学习和研究目的
- 不保证未来的可用性和稳定性
- 服务端协议可能随时变更导致功能失效

## 安装

```bash
# 从本地安装
git clone https://github.com/starccy/doubaoime-asr.git
cd doubaoime-asr
pip install -e .

# 或从 Git 仓库安装
pip install git+https://github.com/starccy/doubaoime-asr.git
```

### 系统依赖

本项目依赖 Opus 音频编解码库，需要先安装系统库：

```bash
# Debian/Ubuntu
sudo apt install libopus0

# Arch Linux
sudo pacman -S opus

# macOS
brew install opus
```

Windows x64（conda-forge 预编译二进制，无需本机编译）：

```powershell
conda install -c conda-forge libopus
$env:PATH="$env:CONDA_PREFIX\Library\bin;$env:PATH"
```

Windows 用户也可直接下载 conda-forge 的 `win-64` 包，提取 `Library/bin/opus.dll` 并将 DLL 所在目录加入 `PATH`。`opuslib` 是通过 ctypes 加载该 DLL 的 Python 封装；安装 Python 封装不需要本机编译 libopus C 库。

## 快速开始
### 基本用法

```python
import asyncio
from doubaoime_asr import transcribe, ASRConfig

async def main():
    # 配置（首次运行会自动注册设备，并将凭据保存到指定文件）
    config = ASRConfig(credential_path="./credentials.json")

    # 识别音频文件
    result = await transcribe("audio.wav", config=config)
    print(f"识别结果: {result}")

asyncio.run(main())
```

### 流式识别

如果需要获取中间结果或更详细的状态信息，可以使用 `transcribe_stream`：

```python
import asyncio
from doubaoime_asr import transcribe_stream, ASRConfig, ResponseType

async def main():
    config = ASRConfig(credential_path="./credentials.json")

    async for response in transcribe_stream("audio.wav", config=config):
        match response.type:
            case ResponseType.INTERIM_RESULT:
                print(f"[中间结果] {response.text}")
            case ResponseType.FINAL_RESULT:
                print(f"[最终结果] {response.text}")
            case ResponseType.ERROR:
                print(f"[错误] {response.error_msg}")

asyncio.run(main())
```

### 实时麦克风识别

实时语音识别需要配合音频采集库使用，请参考 [examples/mic_realtime.py](examples/mic_realtime.py)。

运行示例需要安装额外依赖：

```bash
pip install sounddevice numpy
# 或
pip install doubaoime-asr[examples]
```

## API 参考

### transcribe

非流式语音识别，直接返回最终结果。

```python
async def transcribe(
    audio: str | Path | bytes,
    *,
    config: ASRConfig | None = None,
    on_interim: Callable[[str], None] | None = None,
    realtime: bool = False,
) -> str
```

参数：
- `audio`: 音频文件路径或 PCM 字节数据
- `config`: ASR 配置
- `on_interim`: 中间结果回调
- `realtime`: 是否模拟实时发送（每个音频数据帧之间加入固定的发送延迟）
    - `True`: 模拟实时发送，加入固定的延迟，表现得更像正常的客户端，但会增加整体识别时间
    - `False`: 尽可能快地发送所有数据帧，整体识别时间更短（貌似也不会被风控）

### transcribe_stream

流式语音识别，返回 `ASRResponse` 异步迭代器。

```python
async def transcribe_stream(
    audio: str | Path | bytes,
    *,
    config: ASRConfig | None = None,
    realtime: bool = False,
) -> AsyncIterator[ASRResponse]
```

### transcribe_realtime

实时流式语音识别，接收 PCM 音频数据的异步迭代器。

```python
async def transcribe_realtime(
    audio_source: AsyncIterator[bytes],
    *,
    config: ASRConfig | None = None,
) -> AsyncIterator[ASRResponse]
```

### ASRConfig

配置类，支持以下主要参数：

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `credential_path` | str | None | 凭据缓存文件路径 |
| `device_id` | str | None | 设备 ID（空则自动注册） |
| `token` | str | None | 认证 Token（空则自动获取） |
| `sample_rate` | int | 16000 | 采样率 |
| `channels` | int | 1 | 声道数 |
| `enable_punctuation` | bool | True | 是否启用标点 |
| `max_attempts` | int | 3 | 上游瞬时错误的整体重试次数 |
| `retry_backoff` | float | 0.5 | 重试退避基数（秒），随尝试次数递增 |
| `retry_drain_timeout` | float | 30.0 | 实时流重试前等待音频源结束（客户端 commit）的最长秒数；需覆盖一整句话的时长，commit 时会立即结束，30 秒仅为上限 |

### ResponseType

响应类型枚举：

| 类型 | 说明 |
|------|------|
| `TASK_STARTED` | 任务已启动 |
| `SESSION_STARTED` | 会话已启动 |
| `VAD_START` | 检测到语音开始 |
| `INTERIM_RESULT` | 中间识别结果 |
| `FINAL_RESULT` | 最终识别结果 |
| `SESSION_FINISHED` | 会话结束 |
| `ERROR` | 错误 |

## HTTP / WebSocket 服务端

文件接口提供有限的 faster-whisper 风格兼容子集；实时 WebSocket 遵循 OpenAI Realtime API 事件规范（transcription-only 子集）。两者均不宣称对应 API 的全量兼容。

### Docker 部署（推荐）

**方式一：使用预构建镜像**

```bash
docker run -d \
  --name doubaoime-asr \
  -p 8000:8000 \
  -v ./data:/data \
  -e API_KEY="your-api-key" \
  -e CREDENTIAL_PATH="/data/credentials.json" \
  ghcr.io/uf-hy/doubaoime-asr:main
```

**方式二：从源码构建**

```bash
git clone https://github.com/uf-hy/doubaoime-asr.git
cd doubaoime-asr

# 复制并编辑配置
cp .env.example .env

docker compose up -d
```

### 环境变量

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `API_KEY` | 空（不启用认证） | HTTP/WebSocket 接口的 Bearer Token，留空则任何人都可以调用 |
| `CREDENTIAL_PATH` | `./credentials.json` | 设备凭据缓存路径，Docker 中建议设为 `/data/credentials.json` |
| `MAX_UPLOAD_BYTES` | `26214400` | 文件转录上传大小上限（字节） |
| `MAX_WS_CHUNK_BYTES` | `65536` | WebSocket 单个音频 chunk 大小上限（字节） |
| `MAX_WS_UTTERANCE_BYTES` | `26214400` | WebSocket 单轮音频大小上限（字节） |
| `AUDIO_IDLE_TIMEOUT_SECONDS` | `30` | WebSocket 音频源等待后续 chunk 的空闲超时 |
| `WS_IDLE_TIMEOUT_SECONDS` | `120` | WebSocket 连接空闲超时 |
| `ASR_MAX_CONCURRENCY` | `1` | 当前进程同时运行的 ASR 任务上限 |
| `ASR_MAX_QUEUE` | `32` | FIFO 等待队列容量；`0` 表示不排队 |
| `ASR_QUEUE_TIMEOUT_SECONDS` | `30` | 排队等待执行槽的超时 |

> 凭据文件会在首次请求时自动生成（自动注册虚拟设备），挂载 `./data:/data` 可以持久化凭据避免重复注册。内部 ASR 调度为单进程 FIFO 队列，具体并发、排队和多 worker 限制见 [内部任务调度说明](docs/task-scheduler.md)。

### 手动运行（不用 Docker）

```bash
pip install doubaoime-asr[server]

cp .env.example .env
# 编辑 .env，将 API_KEY 替换为随机长密钥

python server.py
```

`server.py` 会自动读取项目根目录的 `.env`，与 Docker Compose 的 `env_file` 行为一致。也可以用 `export` 或 IDE 运行配置注入环境变量；已存在的进程变量优先于 `.env`，不会被覆盖。

### 接口说明

| 端点 | 方法 | 说明 |
|------|------|------|
| `/v1/audio/transcriptions` | POST | faster-whisper 风格文件转录子集（详见 [文件转录兼容范围](docs/file-transcription.md)） |
| `/v1/realtime` | WebSocket | OpenAI Realtime 兼容的实时转写协议（transcription 子集，详见 [实时 WebSocket 协议](docs/realtime-websocket.md)） |
| `/v1/models` | GET | 模型列表 |

非流式识别示例：

```bash
curl -X POST http://localhost:8000/v1/audio/transcriptions \
  -H "Authorization: Bearer your-api-key" \
  -F "file=@audio.wav" \
  -F "model=doubao-asr"
```

## 凭据管理

首次使用时会自动向服务器注册虚拟设备（设备参数定义在 `constants.py` 的 `DEFAULT_DEVICE_CONFIG` 中）并获取认证 Token。

推荐指定 `credential_path` 参数，凭据会自动缓存到文件，避免重复注册：

```python
config = ASRConfig(credential_path="~/.config/doubaoime-asr/credentials.json")
```
