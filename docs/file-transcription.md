# 文件转录接口兼容范围

`POST /v1/audio/transcriptions` 提供 faster-whisper 风格的 multipart 文件转录入口。它只承诺下表中的已实现子集，不宣称完整复刻 faster-whisper、OpenAI Audio API 或其他 Whisper 服务。

## 已支持

| 参数 | 当前行为 |
| --- | --- |
| `file` | 必填；分块写入受控临时文件，默认最大 25 MiB，可通过 `MAX_UPLOAD_BYTES` 调整 |
| `model` | 可省略，默认 `doubao-asr`；只接受该模型标识，其他值返回 HTTP 422 |
| `response_format=json` | 返回 `{"text":"..."}` |
| `response_format=text` | 返回 `text/plain` 识别文本 |

## 明确不支持

| 参数/格式 | 行为与原因 |
| --- | --- |
| `language` | 若提供则返回 422；当前 SDK adapter 没有可验证的语言覆盖配置 |
| `prompt` | 非空时返回 422；底层 SDK 没有 prompt 参数 |
| `temperature` | 若提供则返回 422；底层 SDK 没有温度参数 |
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

单元测试覆盖格式渲染、参数拒绝、空文件、大小限制、临时文件清理和上游错误映射。真实 SDK 文件识别在 Windows x64 环境完成过端到端验证；该验证不意味着 SDK 支持语言提示、时间戳或 prompt。
