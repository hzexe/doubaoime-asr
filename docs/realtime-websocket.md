# 实时 WebSocket 协议

## 协议边界

`/v1/realtime` 是本项目定义的服务端 JSON/binary 协议，不是 OpenAI Realtime API，也不是把豆包 IME 上游 Protobuf 直接暴露给客户端。

上游连接、设备认证、Opus 编码、Protobuf 消息和响应解析仍由本仓库的 Doubao IME SDK 与 #3 Engine adapter 负责。服务端只接受 PCM 音频并映射已归一化的 `EngineEvent`。本服务协议的字段不应被误认为豆包上游字段。

## 已验证的上游依据

- `doubaoime_asr/config.py`：`ASRConfig.sample_rate=16000`、`channels=1`、`frame_duration_ms=20`。
- `doubaoime_asr/asr.py`：`transcribe_realtime()` 接受 16-bit PCM 异步音频源；`_send_audio_realtime()` 按配置帧长编码 Opus 并发送 SDK 构造的请求；突发到达的缓冲 PCM 会按音频时钟自适应节流，实时到达的麦克风数据不会被重复延迟；音频源结束后发送 `FinishSession`，收到 `SessionFinished` 后发送 `FinishTask` 释放云端任务，并短暂等待 `TaskFinished` 确认（确认缺失不会否定已完成的识别结果）。
- `doubaoime_asr/asr.proto`：上游请求/响应是 Protobuf `AsrRequest` / `AsrResponse`，请求方法包括 `StartTask`、`StartSession`、`TaskRequest`、`FinishSession`、`FinishTask`；响应消息类型包含 `TaskStarted`、`SessionStarted`、`TaskFailed`、`SessionFailed`、`SessionFinished`、`TaskFinished`。
- `doubaoime_asr/asr.py::_parse_response` 与 `doubaoime_asr/engine.py`：SDK 结果被归一化为 VAD start、partial snapshot、final、session finished、error。主文本取 `results[0].text`（两遍/三遍识别时后续 results 可能是未格式化备选文本）。SDK 的 partial 是当前 VAD 分段内的文本快照；长音频可产生多个分段 `FINAL_RESULT`（每段互不包含）；没有可验证的 offset/replacement 语义或音频时间戳。

## 行为状态与取舍

- **已验证的 SDK 行为**：音频输入为 16 kHz mono PCM16；SDK 内部进行 Opus 编码并发送 Protobuf 请求，突发 PCM 输入按帧长节流而实时输入不额外延迟；音频源正常结束后发送 `FinishSession`，收到 `SessionFinished` 后发送 `FinishTask` 释放云端 task，并短暂等待 `TaskFinished` 确认；确认超时或缺失不会把已完成的识别结果改成错误；上游识别错误或客户端取消已建立的 session 时也会尽力发送 `FinishTask`（不阻塞等待确认）；Engine adapter 输出 VAD、partial snapshot、final、session-finished 和 error，其中 long audio 可能输出多个分段 final。
- **偶发上游瞬时错误重试**：参考社区项目（gfreezy/DoubaoASR、fcitx5-vinput/vinput-registry、royess/doubao-ime-linux）的联调记录与本次实测均表明，网关在后端 RPC 阶段偶发返回 `SessionFailed` status_code=50700000 `service discovery failure`，同一音频重连重试即可恢复，凭据本身仍有效。SDK 在尚未向调用方输出任何 partial/final 之前，会用新的上游连接和新的 `request_id` 整体重试（`ASRConfig.max_attempts` 默认 3，`ASRConfig.retry_backoff` 默认 0.5 秒）；瞬时错误判定覆盖 `status_code=50700000`、`service discovery failure` 与 `rpc error: code = 2` 文本；会话初始化（StartTask / StartSession）阶段抛出的瞬时错误同样纳入重试。仅收到 VAD_START 不视为已输出文本，不阻断重试（重放音频会再次触发 `transcription.speech_started`）。流式路径在瞬时错误时若音频源尚未结束，会继续读取并缓存剩余 PCM，等客户端 commit（最长 `ASRConfig.retry_drain_timeout`，默认 2 秒）后用完整音频重放；等待超时、超过 25 MiB 记录上限或已输出 partial/final 时不重试。服务端重试耗尽或无法重放时，`transcription.error` 的 `error.retryable=true` 表示调用方可用新连接重发该 utterance；重试耗尽后原样返回上游错误。
- **本服务定义的私有传输约定**：`session.configure`、`audio.append`、`audio.commit`、`audio.clear`、`session.close` 及 `session.*` / `transcription.*` 服务端事件。它们只存在于本项目客户端与服务端之间，不声称是豆包上游字段或消息。
- **基于 SDK 生命周期的实现取舍**：每次 `audio.commit` 结束一个音频源并关闭一轮上游 SDK session；下一轮创建新的 SDK session。SDK 没有证明可复用已结束的 session，因此不在 commit 后复用同一个上游流。
- **未知/不支持**：上游应用层心跳格式、partial 的 offset/correction 语义、音频时间戳和字幕 segment 均没有足够依据；本服务不伪造这些字段。连接保活使用 WebSocket 传输层 ping/pong。

## 音频契约

- 编码：signed 16-bit little-endian PCM（PCM16）。
- 采样率：16,000 Hz。
- 声道：mono。
- 输入可以是 WebSocket binary frame，或 JSON `audio.append` 消息中的 Base64 字符串。
- PCM16 chunk 必须为偶数字节；默认单 chunk 上限 64 KiB，单 utterance 上限 25 MiB。Base64 JSON chunk 在解码前也会按编码长度限制，避免先分配超大解码缓冲。
- 队列容量为 100 个 chunk；生产端受队列背压约束。
- 默认等待后续音频的空闲超时为 30 秒，可通过 `AUDIO_IDLE_TIMEOUT_SECONDS` 配置。
- 默认连接空闲超时为 120 秒，可通过 `WS_IDLE_TIMEOUT_SECONDS` 配置；超时发送 `protocol.error` 后以 4408 关闭。
- Uvicorn WebSocket 单帧上限为 128 KiB；传输层 ping 间隔和 pong 超时均为 20 秒。应用层不另造心跳消息。

服务端不接受只修改采样率元数据的“伪重采样”。当前只接受 16 kHz mono PCM16；其他格式需由客户端先转换。

## 客户端消息

所有 JSON 消息必须是带字符串 `type` 的 JSON object。

| type | 字段 | 语义 |
| --- | --- | --- |
| `session.configure` | `audio.format`、`audio.sample_rate`、`audio.channels` | 可选；只能声明 `pcm_s16le` / 16000 / 1。音频开始后配置不可变 |
| binary frame | 原始 PCM16 bytes | 追加音频数据 |
| `audio.append` | `audio` | Base64 编码的 PCM16 chunk，与 binary frame 等价 |
| `audio.commit` | 无 | 结束当前 utterance 的音频源；服务端等待该上游 SDK session 结束 |
| `audio.clear` | 无 | 取消并丢弃尚未 commit 的当前 utterance；不能撤回已经发往上游的音频 |
| `session.close` | 无 | 取消未完成 utterance 并正常关闭连接 |

每次成功 commit 都使用一个独立的上游 SDK session。客户端可以在同一 WebSocket 连接内连续提交多轮音频；服务端等待本轮 session 结束后才接受下一轮音频。

## 服务端事件

| type | 字段 | 来源/语义 |
| --- | --- | --- |
| `session.ready` | `session_id`、`audio`、`limits` | 连接建立后发送；公布固定音频格式和限制 |
| `session.configured` | `session_id`、`audio` | 配置校验成功 |
| `transcription.speech_started` | `session_id`、`utterance_id` | 对应 Engine `VAD_START` |
| `transcription.partial` | `session_id`、`utterance_id`、`text` | 对应 Engine `PARTIAL`；`text` 是当前 VAD 分段的最新快照，客户端应整体替换本段临时文本，不应拼接为 delta |
| `transcription.final` | `session_id`、`utterance_id`、`text` | 对应 Engine `FINAL`；长音频按 VAD 分段时一个 utterance 可能收到多个 final，每段文本互不包含，客户端应按到达顺序拼接 |
| `transcription.finished` | `session_id`、`utterance_id` | 对应 Engine `SESSION_FINISHED` |
| `transcription.error` | `session_id`、`utterance_id`、`error` | 对应 Engine `ERROR` 或未知运行异常；保留来源，未知错误不伪造 code；可重试的瞬时上游错误带 `error.retryable=true` |
| `audio.committed` | `session_id`、`utterance_id` | 本轮 SDK session 正常结束后发送 |
| `audio.cleared` | `session_id` | 当前未 commit 的 utterance 已取消 |
| `protocol.error` | `error.message`、可选 `event` | JSON、消息类型、音频格式或大小校验失败 |
| `session.closed` | `session_id` | 客户端主动关闭前发送 |

事件会带 `event_id`。本协议不生成时间戳、segment、partial offset 或 correction 字段，因为当前 SDK 事件没有提供这些信息。服务端不额外定义应用层心跳；WebSocket ping/pong 属于传输层。

## 认证

- 若配置了 `API_KEY`，客户端必须发送 `Authorization: Bearer <API_KEY>`，或使用 `?api_key=<API_KEY>`。
- 未配置 `API_KEY` 时关闭鉴权，仅适合可信隔离环境。
- 不把 API Key 塞入 WebSocket subprotocol。

## 错误与关闭

- 无效 JSON、未知消息类型、非法 Base64、空 commit、奇数字节 PCM、不支持的采样率/声道/格式及超限 chunk 返回 `protocol.error`；连接保持打开，客户端可修正后继续。
- 上游/适配层失败返回 `transcription.error`。若 SDK 未提供可确认的错误码，`error` 中不包含自创 code。可重试的瞬时上游错误（服务端自动重试耗尽或无法重放）带 `error.retryable=true`，客户端可用新连接重发该 utterance。
- 客户端断开、`session.close`、`audio.clear` 时取消当前任务并关闭底层异步流；取消不会伪装为普通识别成功。
- 当前每个 utterance 使用单独上游 session；commit 后结束当前音频源并触发 SDK 的 `FinishSession`，收到 `SessionFinished` 后发送 `FinishTask` 释放服务端任务与设备并发额度，并短时间等待 `TaskFinished` 确认；确认超时不会丢弃已完成的 FINAL_RESULT/终态事件。若客户端取消已建立的 session，SDK 清理路径也会尽力发送 `FinishTask`。多轮 commit 由新的 SDK session 承接，不复用已结束的 producer。

## 可运行客户端

`examples/realtime_ws_client.py` 发送本地 16 kHz mono PCM16 raw 文件。WAV/MP3 等容器格式需先解码/重采样为该契约格式。

```powershell
python examples/realtime_ws_client.py ws://127.0.0.1:8000/v1/realtime .\audio-16k-mono.pcm --api-key $env:API_KEY --realtime
```

## 测试

`tests/test_websocket_api.py` 覆盖双轮 commit、partial 快照回改、final 顺序、SDK 错误来源/错误码映射、未知异常脱敏、配置拒绝、非法 JSON/Base64、空音频、chunk 限制、clear/取消、客户端断开、音频源空闲超时、连接空闲超时和鉴权。`tests/test_delta.py` 另用 Uvicorn + WebSocket 客户端执行服务端集成 smoke test。真实上游 SDK 联调需使用有效设备凭据与可用豆包上游；mock 测试不代替真实联调。
