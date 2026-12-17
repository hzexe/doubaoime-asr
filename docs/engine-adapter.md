# ASR Engine 适配层

## 目标与边界

`doubaoime_asr.engine` 是 HTTP/WS API 与底层 SDK 之间唯一的 ASR 适配边界。API 层只消费 `ASREngine`、`EngineEvent` 和 `EngineError`，不依赖 SDK 的 `ResponseType`、`ASRResponse` 或 `ASRError`。

当前实现保留既有 Doubao IME SDK，不把其他 Doubao 项目的帧格式、认证方式或事件语义视为可互换实现。

## 接口

- `ASREngine.transcribe_file(audio)`：文件/完整音频识别，异步产出统一事件。
- `ASREngine.transcribe_stream(audio_source)`：接收 16-bit PCM 异步音频迭代器，异步产出统一事件。
- `DoubaoIMEEngine`：当前 SDK 的 adapter；通过 `client_factory` 注入点隔离 SDK 客户端，便于 mock 测试。

### 统一事件

| 类型 | 含义 | SDK 对应项 |
| --- | --- | --- |
| `vad_start` | 检测到语音开始 | `ResponseType.VAD_START` |
| `partial` | 中间识别文本快照 | `ResponseType.INTERIM_RESULT` |
| `final` | 最终识别文本 | `ResponseType.FINAL_RESULT` |
| `session_finished` | 上游会话结束 | `ResponseType.SESSION_FINISHED` |
| `error` | 识别或适配失败 | `ResponseType.ERROR` 或异常 |

`TASK_STARTED`、`SESSION_STARTED` 和 `HEARTBEAT` 是 SDK 生命周期/传输事件，不作为用户识别事件向 API 层透传。

## 错误模型

`EngineError` 包含 `message`、`source`、可选 `code`、`exception_type` 和仅供内部诊断的 `raw` 原始对象。

- SDK 明确返回错误事件或抛出 `ASRError` 时，`source` 标记为 `doubaoime_asr`，保留原始响应对象。
- 其他异常（包括超时）标记为 `source=unknown`，保留异常类型和原始异常。
- 当前 SDK 响应对象没有可确认的标准错误码字段，因此 `code` 保持为空；对外序列化时不生成 `asr_error` 等自定义标准码。
- `raw` 不序列化给客户端，避免意外暴露内部对象/敏感上下文；API 只输出可诊断的来源、异常类型和消息。
- SDK 若在未发送 `SESSION_FINISHED` / 错误事件前结束迭代器（例如内部接收超时后静默退出），adapter 会产生 `source=unknown` 的终止事件错误，避免把不完整会话伪装成成功。

## 生命周期

adapter 使用异步上下文管理底层客户端，并在正常结束、错误或取消时显式关闭 SDK 异步迭代器（`aclose`）。取消异常原样向上传播，不转换为普通错误事件。超时按异常映射规则输出，来源无法确认时保持 `unknown`。

## 证据与限制

事件映射只依据本仓库 `doubaoime_asr/asr.py` 中的 `ResponseType` / `_parse_response`，以及 `doubaoime_asr/asr.proto`。当前没有证据支持额外的错误码映射，也不推断上游未暴露的错误字段。真实豆包账号/网络的集成验证仍需有效凭据与可用上游；mock 单测只验证 adapter 的内部契约，不代替真实 SDK 联调。
