# 文件转录接口兼容范围

`POST /v1/audio/transcriptions` 提供 faster-whisper 风格的 multipart 文件转录入口。它只承诺下表中的已实现子集，不宣称完整复刻 faster-whisper、OpenAI Audio API 或其他 Whisper 服务。

## 已支持

| 参数 | 当前行为 |
| --- | --- |
| `file` | 必填；分块写入受控临时文件，默认最大 25 MiB，可通过 `MAX_UPLOAD_BYTES` 调整 |
| `model` | 可省略，默认 `doubao-asr`；只接受该模型标识，其他值返回 HTTP 422 |
| `response_format=json` | 返回 `{"text":"..."}` |
| `response_format=text` | 返回 `text/plain` 识别文本 |

## 接受但忽略（兼容其它客户端）

为兼容把 OpenAI Audio / faster-whisper 风格参数一并转发过来的客户端，以下参数**允许传值且不会返回 422**，但会被服务端忽略，并在控制台/WARNING 日志中明确告警；识别结果与不传这些参数时一致。

| 参数 | 当前行为 |
| --- | --- |
| `language` | 可传任意值，忽略并告警；当前 SDK adapter 没有可验证的语言覆盖配置 |
| `prompt` | 可传非空值，忽略并告警；底层 SDK 没有 prompt 参数 |
| `temperature` | 可传任意值，忽略并告警；底层 SDK 没有温度参数 |

告警示例（stderr / uvicorn 日志）：

```
WARNING  Ignoring compatibility parameter 'language'='en': unsupported by the current ASR engine
```

告警仅表示参数未生效，不代表请求失败；不传这三个参数时不会产生该告警。

## 明确不支持

| 参数/格式 | 行为与原因 |
| --- | --- |
| `timestamp_granularities` | 非空时返回 422；底层事件不提供时间戳/片段边界 |
| `verbose_json`、`srt`、`vtt` | 返回 422；不会伪造空 segments、时间戳或字幕 |

上传为空返回 422，超过 `MAX_UPLOAD_BYTES` 返回 413。临时文件在成功、失败和取消路径的 `finally` 中清理。上游引擎事件错误返回 502，并保留 adapter 可公开的来源/异常信息；未知错误不映射为自创标准错误码。

## 示例

```bash
curl -X POST http://localhost:8000/v1/audio/transcriptions \
  -H "Authorization: Bearer $API_KEY" \
  -F "file=@sample.wav" \
  -F "model=doubao-asr" \
  -F "response_format=json"
```

## 验证边界

单元测试覆盖格式渲染、兼容性参数告警与忽略、参数拒绝、空文件、大小限制、临时文件清理和上游错误映射。真实 SDK 文件识别在 Windows x64 环境完成过端到端验证；该验证不意味着 SDK 支持语言提示、时间戳、prompt 或温度参数。
