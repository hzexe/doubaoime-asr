# 工程基线

> 状态：2026-12-17；已在 Windows x64 / Python 3.14.9 环境完成设备注册、ASR Token 获取、libopus 1.6.1 DLL 编码及中文 WAV→WebSocket→最终文本的端到端 smoke test（识别结果：`你好，这是豆包语音识别联调测试。`）。这仅证明本次环境和时点可用，不代表官方 API 或持续可用性。

## 1. 项目与运行入口

- Python 包：`doubaoime-asr`，当前项目发行版本为 `0.2.0`，要求 Python `>=3.11`。
- 核心客户端：`doubaoime_asr/`；协议定义：`doubaoime_asr/asr.proto`；Protobuf 生成代码：`asr_pb2.py` / `asr_pb2.pyi`。
- HTTP/WS 服务入口：仓库根目录 `server.py`，通过 `python server.py` 启动；Docker 默认执行同一入口。
- 配置：`ASRConfig` 在 `doubaoime_asr/config.py`；服务端环境变量在 `server.py` 读取，示例见 `.env.example`。
- 容器：`Dockerfile` 基于 `python:3.12-slim`，安装系统 `libopus0`；`docker-compose.yml` 将 `./data` 挂载到 `/data`。

## 2. 新环境启动

### 本地开发（Python 3.11+）

```bash
# 使用 uv（按 uv.lock 安装锁定依赖）
uv sync --extra dev --extra server
uv run python server.py
```

也可使用 pip：

```bash
python -m venv .venv
# Linux/macOS: source .venv/bin/activate
# Windows PowerShell: .venv\\Scripts\\Activate.ps1
python -m pip install -e ".[dev,server]"
```

系统还需可被 `opuslib` 找到的 Opus 动态库。Debian/Ubuntu：`sudo apt-get install libopus0`；macOS：`brew install opus`；Windows x64 优先使用 conda-forge 的 `libopus 1.6.1` 预编译包（[下载包](https://conda.anaconda.org/conda-forge/win-64/libopus-1.6.1-h6a83c73_1.conda)），提取 `Library/bin/opus.dll` 并将该目录加入 `PATH`。本机验证的 DLL SHA256：`39b603e3d9594748f9d08ebd3f5b5afb2b4976181f9162497487aafa26d54805`；包 MD5：`4879aae1cb275721f9f9429db296b250`。`opuslib` 是 ctypes Python 封装，PyPI 3.0.1 发行物为 sdist；安装该 Python 包可能触发 setuptools 构建 wheel，但不会编译 libopus C 库。

复制配置并编辑密钥：
```bash
cp .env.example .env
python server.py
```

`server.py` 启动时会调用 `python-dotenv` 的 `load_dotenv()` 读取 `.env`，因此本地运行和 Docker Compose（`env_file: .env`）的配置来源一致：都来自 `.env`。已存在的进程环境变量优先级更高，不会被 `.env` 覆盖，所以 shell/IDE 显式设置的变量或容器注入的 `env_file` 值始终生效。

### Docker Compose

```bash
cp .env.example .env
# 编辑 .env，将 API_KEY 替换为随机长密钥

docker compose up --build -d
docker compose ps
curl http://127.0.0.1:8000/healthz
curl http://127.0.0.1:8000/readyz
docker compose logs -f doubaoime-asr
```

停止：`docker compose down`。持久化凭据位于宿主机 `./data/credentials.json`；首次启动时如果文件不存在，SDK 会自动注册设备、获取 ASR Token 并写入该文件，后续启动直接复用。该目录包含敏感设备凭据，不应提交版本库或公开分享。

凭据初始化行为：

- 文件不存在：自动注册设备并获取 Token，成功后原子写入；POSIX 系统权限限制为仅文件所有者可读写。
- 文件存在且有效：直接复用设备 ID 和 Token，不重复注册。
- 文件存在但 Token 为空：保留已有设备 ID，仅重新获取 Token 并更新缓存。
- 文件存在但 JSON 损坏或缺少设备 ID：启动初始化明确报错，不自动覆盖，以免丢失原有凭据。
- 同一凭据路径的并发初始化通过锁文件串行化，避免多个进程重复注册。

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `API_KEY` | 空字符串 | Bearer API Key；空值会关闭 HTTP/WS 鉴权，仅可用于可信的本机隔离环境 |
| `CREDENTIAL_PATH` | `./credentials.json` | 底层 SDK 设备凭据缓存文件；容器建议 `/data/credentials.json` |
| `HOST` | `0.0.0.0` | HTTP 监听地址 |
| `PORT` | `8000` | HTTP 监听端口，必须为整数 |

`.env.example` 只包含占位值。真实密钥和 `credentials.json` 不得写入源码、测试 fixture、日志或 Issue。
## 4. 健康检查

- `GET /healthz`：进程存活探针，不初始化 ASR 配置、不注册设备、不访问豆包上游。
- `GET /readyz`：HTTP 应用路由就绪探针；**不**保证上游账号、设备凭据或豆包服务可用。
- Docker `HEALTHCHECK` 调用 `/healthz`。上游可用性需通过显式诊断/集成测试检查，不应让容器存活探针隐式触发设备注册。

## 5. SDK 与协议证据

- 本仓库 Python 项目发行版本：`0.2.0`（`pyproject.toml`）；这不是独立上游 SDK 的版本号。当前 SDK 实现随仓库源码一同维护，协议定义见 `doubaoime_asr/asr.proto`，Python 依赖实际锁定版本见 `uv.lock`。
- 本仓库基线提交：`6e216129f0180701abe2b082617ba66adbd865ae`（`docs: add Doubao ASR refactoring research report`）。
- Protobuf 字段定义以 `doubaoime_asr/asr.proto` 为仓库内可复查依据；消息构建/解析逻辑位于 `doubaoime_asr/asr.py`，设备注册和 token 获取逻辑位于 `device.py` / `config.py`。
- 研究记录：`docs/research/doubao_asr_research_2026-12-17.md`。它明确标记为静态源码/公开资料审查，未完成真实音频端到端验证。
- 当前可确认的是本仓库代码如何构建 StartTask、StartSession、TaskRequest、FinishSession 以及解析 TaskStarted、SessionStarted、SessionFinished、TaskFailed、SessionFailed 等消息；这不等同于对服务端全部协议行为的实测确认。任何新增字段、错误码或事件语义必须附 SDK 源码、Protobuf 定义、可复现抓包或真实上游测试依据。
- 更新 SDK 时记录包版本、Git commit、Protobuf schema 差异和回归结果；未经验证的上游行为标记为未知，不写成已支持事实。

## 6. 许可证与代码复用边界

- 当前仓库和所检查的 `uf-hy/doubaoime-asr` 上游仓库均未发现根目录 `LICENSE` 文件；`pyproject.toml` 也未声明 `license`。因此目前**不能据此认定底层 SDK 源码可被再分发、修改或商用**，也不能替项目作者擅自选择本项目许可证。
- `uf-hy/doubaoime-asr` 的 GitHub 页面显示其 fork 来源为 `yangmoling/doubaoime-asr`。在权利人补充明确许可证/授权前，后续改造应避免从其他无明确授权的仓库复制实现；对现有继承代码的分发权风险需由项目维护者确认。
- Python 直接依赖及锁文件：`miniaudio`、`opuslib`、`protobuf`、`pydantic`、`requests`、`websockets`；可选依赖包括 `grpcio-tools`、`pytest`、`pytest-asyncio`、`sounddevice`、`numpy`、`fastapi`、`uvicorn`、`python-multipart`。其中 PyPI 元数据可见 `miniaudio` 为 MIT、`opuslib` 为 BSD-3-Clause；其余直接/传递依赖的具体版本许可证应在发布前按锁文件运行许可证扫描，并核对发行包内 LICENSE/NOTICE，不能只凭项目名推断。
- 容器基础镜像 `python:3.12-slim`、系统 `libopus0`、GitHub Actions 使用的第三方 Action 也属于供应链/许可证核查范围。
- 发布前阻塞项：取得底层 SDK 权利人对源码授权/许可证的明确说明；决定本仓库原创代码的许可证；生成完整依赖及容器组件 SBOM/许可证清单；保留适用的版权与 NOTICE 文件。

## 7. 已知限制与后续

- 当前健康探针只表示应用存活/路由就绪，不表示豆包上游可达。
- 本机已完成真实设备注册、ASR Token 获取及中文音频 WebSocket ASR smoke test；其他环境仍需验证其网络/代理、设备注册和上游服务可用性。
- Windows 若 WebSocket 库从系统代理读取到不支持的 `socks://` URI，且豆包域名可直连，可将 `frontier-audio-ime-ws.doubao.com,.doubao.com` 加入用户级 `NO_PROXY`；本机已验证该域名直连可用。
- API 兼容范围、WS 协议字段、采样率/多轮会话语义和错误映射分别由后续 Issue 明确，本文不宣称尚未实现的兼容能力。