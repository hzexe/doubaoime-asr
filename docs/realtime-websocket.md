# 实时 WebSocket 协议

## 协议定位

`/v1/realtime` 实现 **OpenAI Realtime API 的 WebSocket 事件规范**，面向 transcription-only（纯转写）会话。客户端使用 OpenAI Realtime 风格的事件名、信封和语义；服务端不要求任何自定义握手事件。

上游连接、设备认证、Opus 编码、Protobuf 消息和响应解析仍由本仓库的 Doubao IME SDK 与 Engine adapter 负责。服务端只接受 PCM 音频并把归一化的 `EngineEvent` 映射为 OpenAI Realtime 事件。

**兼容范围（重要）**：仅实现会话生命周期、输入音频缓冲、VAD 事件和输入音频转写事件。本服务没有大模型，不生成音频响应，因此 `response.create` / `response.cancel` 会返回 `error`。不实现 WebRTC 传输，不实现 conversation 上下文管理、工具调用、语音输出。

## 已验证的上游依据

- `doubaoime_asr/config.py`：`ASRConfig.sample_rate=16000`、`channels=1`、`frame_duration_ms=20`。
- `doubaoime_asr/asr.py`：`transcribe_realtime()` 接受 16-bit PCM 异步音频源；`_send_audio_realtime()` 按配置帧长编码 Opus 并发送 SDK 构造的请求；突发到达的缓冲 PCM 会按音频时钟自适应节流，实时到达的麦克风数据不会被重复延迟；音频源结束后发送 `FinishSession`，收到 `SessionFinished` 后发送 `FinishTask` 释放云端任务，并短暂等待 `TaskFinished` 确认（确认缺失不会否定已完成的识别结果）。
- `doubaoime_asr/asr.proto`：上游请求/响应是 Protobuf `AsrRequest` / `AsrResponse`，请求方法包括 `StartTask`、`StartSession`、`TaskRequest`、`FinishSession`、`FinishTask`；响应消息类型包含 `TaskStarted`、`SessionStarted`、`TaskFailed`、`SessionFailed`、`SessionFinished`、`TaskFinished`。
- `doubaoime_asr/engine.py`：SDK 结果被归一化为 VAD start、partial snapshot、final、session finished、error。主文本取 `results[0].text`。SDK 的 partial 是当前 VAD 分段内的文本快照；长音频可产生多个分段 `FINAL_RESULT`（每段互不包含）；没有可验证的 offset/replacement 语义或音频时间戳。

## 上游瞬时错误重试

网关在后端 RPC 阶段偶发返回 `SessionFailed`（status_code 50700000 / `rpc error: code = 2` / `service discovery failure`）。SDK 在未输出任何识别文本前，用新连接和新的 request_id 整体重试（`ASRConfig.max_attempts=3`、`retry_backoff=0.5`）；会话初始化阶段的 ASRError 同样纳入。

实时流场景的关键点：瞬时错误可能在客户端还在说话（音频源未结束）时到达，此时必须继续读完整段音频（等客户端 `input_audio_buffer.commit`）才能重放。`ASRConfig.retry_drain_timeout` 默认 30 秒，与音频空闲超时对齐；commit 时 drain 立即结束，30 秒只是上限。若 drain 超时或超过 25 MiB 记录上限，则放弃重试并向下游返回 `error.retryable=true`。

重试决策全过程有日志（logger `doubaoime_asr.asr`，INFO 级别）：记录 attempt、错误分类、是否 surfaced_output、drain 结果与放弃原因。服务端日志级别由 `LOG_LEVEL` 环境变量控制（默认 INFO）。

## 事件信封与映射

所有消息都是带字符串 `type` 的 JSON object。服务端事件带 `event_id`。

### 客户端 → 服务端

| type | 字段 | 语义 |
| --- | --- | --- |
| `session.update` | `session` | 可选；配置会话，见下方「会话配置」 |
| `input_audio_buffer.append` | `audio` | Base64 编码的 PCM16 chunk |
| `input_audio_buffer.commit` | 无 | 结束当前 utterance；触发转写 |
| `input_audio_buffer.clear` | 无 | 取消并丢弃尚未 commit 的当前 utterance |
| binary frame | 原始 PCM16 bytes | **扩展**：等价于 `input_audio_buffer.append`，标准客户端不会发送 |

每次成功 commit 使用一个独立的上游 SDK session。客户端可以在同一 WebSocket 连接内连续提交多轮音频；服务端等待本轮 session 结束后才接受下一轮音频。

### 服务端 → 客户端

| type | 字段 | 来源/语义 |
| --- | --- | --- |
| `session.created` | `session` | 连接建立后发送；公布会话对象与音频格式 |
| `conversation.created` | `conversation` | 连接建立后发送 |
| `session.updated` | `session` | `session.update` 校验成功 |
| `input_audio_buffer.speech_started` | `item_id`、`audio_start_ms` | 对应 Engine `VAD_START` |
| `input_audio_buffer.speech_stopped` | `item_id`、`audio_end_ms` | 对应 Engine `SESSION_FINISHED` |
| `input_audio_buffer.committed` | `item_id`、`previous_item_id` | commit 时立即发送 |
| `input_audio_buffer.cleared` | 无 | 当前未 commit 的 utterance 已取消 |
| `conversation.item.created` | `item`、`previous_item_id` | commit 时创建的 user audio item |
| `conversation.item.input_audio_transcription.delta` | `item_id`、`content_index`、`delta`、`snapshot`（扩展） | 对应 Engine `PARTIAL`；`delta` 为相对上片的增量，`snapshot` 为完整快照 |
| `conversation.item.input_audio_transcription.completed` | `item_id`、`content_index`、`transcript` | 对应 Engine `FINAL`；长音频按 VAD 分段时一个 utterance 可能收到多个 completed |
| `conversation.item.input_audio_transcription.failed` | `item_id`、`content_index`、`error` | 对应 Engine `ERROR` |
| `conversation.item.done` | `item`、`previous_item_id` | 本轮 SDK session 正常结束后发送 |
| `error` | `error` | 协议校验失败或上游/适配层失败；`error` 遵循 OpenAI 结构 |

事件会带 `event_id`。本协议不生成时间戳、segment 或音频时间戳字段，因为当前 SDK 事件没有提供这些信息。服务端不额外定义应用层心跳；WebSocket ping/pong 属于传输层。

**事件顺序**：转录事件严格在 `input_audio_buffer.committed` 之后发送。上游在音频流中产生的 PARTIAL 会先缓冲，commit 后按原顺序 flush，符合 OpenAI Realtime「转录在 buffer 提交后开始」的语义。典型顺序为：`input_audio_buffer.committed` → `conversation.item.created` → `*.delta` × N → `*.completed` → `conversation.item.done`。

**VAD 事件**：`speech_started` / `speech_stopped` 依赖上游是否发出 `VAD_START`。真实豆包 SDK 未必提供该事件，客户端不应把它们当作必需事件；转写结果以 `*.completed` 为准。

## 会话配置

`session.update` 接受 OpenAI Realtime 的 `session` 对象，支持字段：`type`、`model`、`modalities`、`instructions`、`voice`、`input_audio_format`、`output_audio_format`、`input_audio_transcription`、`turn_detection`、`tools`、`tool_choice`。

- `input_audio_format` 只接受 `"pcm16"`；其他值返回 `error`。
- `modalities` 接受任意值但服务端只回显 `["text"]`（无音频输出）。
- `input_audio_transcription` 为 `null` 时不发送 `delta` / `completed` / `failed` 事件；对象（如 `{"model": "doubao-asr"}`）或缺失时启用转写。
- **扩展**字段 `sample_rate`（只接受 16000）与 `channels`（只接受 1）用于显式声明音频契约；标准客户端不发送这些字段，默认即为 16 kHz mono。
- 未知字段返回 `error`，不静默忽略。

## 音频契约

- 编码：OpenAI `pcm16`，即 signed 16-bit little-endian PCM（PCM16）。
- 采样率：16,000 Hz；声道：mono。
- 输入通过 `input_audio_buffer.append` 的 Base64 字符串（或 binary frame 扩展）。
- PCM16 chunk 必须为偶数字节；默认单 chunk 上限 64 KiB，单 utterance 上限 25 MiB。Base64 JSON chunk 在解码前也会按编码长度限制，避免先分配超大解码缓冲。
- 队列容量为 100 个 chunk；生产端受队列背压约束。
- 默认等待后续音频的空闲超时为 30 秒，可通过 `AUDIO_IDLE_TIMEOUT_SECONDS` 配置。
- 默认连接空闲超时为 120 秒，可通过 `WS_IDLE_TIMEOUT_SECONDS` 配置；超时发送 `error` 后以 4408 关闭。
- Uvicorn WebSocket 单帧上限为 128 KiB；传输层 ping 间隔和 pong 超时均为 20 秒。应用层不另造心跳消息。

服务端不接受只修改采样率元数据的“伪重采样”。当前只接受 16 kHz mono PCM16；其他格式需由客户端先转换。

## 兼容性扩展

以下字段为本项目扩展，标准 OpenAI Realtime 客户端会忽略，不影响规范兼容：

- `session` 对象中的 `audio`、`max_chunk_bytes`、`max_utterance_bytes`。
- `conversation.item.input_audio_transcription.delta` 中的 `snapshot`：上游 partial 是完整快照而非 delta，服务端计算前缀增量放入 `delta`，同时用 `snapshot` 保留完整文本，便于客户端整体替换。
- `error.error` 中的 `source`、`retryable`、`exception_type`：保留上游诊断信息；`retryable=true` 表示客户端可用新连接重发该 utterance。
- `session.close` / `session.closed`：优雅关闭的便利事件；标准 OpenAI 客户端直接关闭 WebSocket，不发送这些事件。

## 错误与关闭

- 无效 JSON、未知事件类型、非法 Base64、空 commit、奇数字节 PCM、不支持的采样率/声道/格式及超限 chunk 返回 `error`（`error.type="invalid_request_error"`）；连接保持打开，客户端可修正后继续。
- 上游/适配层失败返回 `error`（`error.type="server_error"`）及 `conversation.item.input_audio_transcription.failed`。若 SDK 未提供可确认的错误码，`code` 保持 `null`，不自创 code。
- 客户端断开或 `input_audio_buffer.clear` 时取消当前任务并关闭底层异步流；取消不会伪装为普通识别成功。
- 当前每个 utterance 使用单独上游 session；commit 后结束当前音频源并触发 SDK 的 `FinishSession`，收到 `SessionFinished` 后发送 `FinishTask` 释放服务端任务与设备并发额度，并短时间等待 `TaskFinished` 确认；确认超时不会丢弃已完成的转写结果。多轮 commit 由新的 SDK session 承接，不复用已结束的 producer。

## 认证

- 若配置了 `API_KEY`，客户端必须发送 `Authorization: Bearer <API_KEY>`，或使用 `?api_key=<API_KEY>`。
- 浏览器场景可用 WebSocket subprotocol：`realtime` 与 `openai-insecure-api-key.<API_KEY>`；服务端会在握手时回显 `realtime`。
- 未配置 `API_KEY` 时关闭鉴权，仅适合可信隔离环境。

## 可运行客户端

`examples/realtime_ws_client.py` 使用 OpenAI Realtime 事件发送本地 16 kHz mono PCM16 raw 文件。WAV/MP3 等容器格式需先解码/重采样为该契约格式。

```powershell
python examples/realtime_ws_client.py ws://127.0.0.1:8000/v1/realtime .\audio-16k-mono.pcm --api-key $env:API_KEY --realtime
```

## 测试

`tests/test_websocket_api.py` 覆盖双轮 commit、partial 快照增量、多段 final 顺序、SDK 错误来源/错误码映射、未知异常脱敏、配置拒绝、非法 JSON/Base64、空音频、chunk 限制、clear/取消、客户端断开、音频源空闲超时、连接空闲超时和鉴权。`tests/test_delta.py` 另用 Uvicorn + WebSocket 客户端执行服务端集成 smoke test。

真实上游端到端验证（2026-12-19）：6 秒 16 kHz mono PCM16 中文语音经 `input_audio_buffer.append` 流式发送后，事件顺序为 `committed` → `item.created` → `delta` × 9 → `completed` → `done`，识别文本与原文完全一致。同一连接连续两轮 commit 均成功且文本一致，`session.close` 正常返回 `session.closed`。验证时上游偶发 `service discovery failure`（`error.retryable=true`），新连接重试后恢复——这是已知的豆包网关瞬时错误，不是协议层问题。真实 SDK 不提供 VAD_START，故 `speech_started` / `speech_stopped` 未出现。
