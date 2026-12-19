# ASR 内部任务调度

## 范围

当前调度器仅用于单进程内部协调 HTTP 文件转录和 WebSocket utterance。它不新增公开 Job API，不提供任务查询、持久化、恢复或跨进程取消语义。

## 默认策略

- 默认并发上限为 1，避免多个请求同时占用可能独占的 Doubao IME ASR 设备/session 资源。
- 等待队列默认最多 32 项，按 FIFO 顺序发放空闲执行槽。
- 等待执行槽默认最多 30 秒；队列已满时立即拒绝。
- HTTP 文件转录在上传落盘后进入调度器；队列满或排队超时返回 HTTP 503，并附带 `Retry-After: 1`。上传临时文件仍由请求的 `finally` 清理。
- WebSocket 按 utterance 申请执行槽。排队期间，服务端继续消费客户端音频并写入 `SpooledTemporaryFile`（内存阈值 1 MiB，超过后自动落盘），因此客户端仍可发送 `input_audio_buffer.commit`，不会因内部队列满而卡住读取循环。获得执行槽后先回放排队音频，再继续实时消费后续 chunk。
- WebSocket 队列满或排队超时会发送 OpenAI Realtime 的 `error` 事件，错误来源为 `scheduler`；当前 utterance 被拒绝，客户端应 commit/clear 后再开始下一轮。

## 配置

| 环境变量 | 默认值 | 含义 |
| --- | ---: | --- |
| `ASR_MAX_CONCURRENCY` | `1` | 当前进程允许同时运行的 ASR 任务数 |
| `ASR_MAX_QUEUE` | `32` | 等待执行槽的最大任务数；设为 `0` 表示不排队 |
| `ASR_QUEUE_TIMEOUT_SECONDS` | `30` | 排队等待超时秒数 |

修改并发上限前应先通过真实 SDK 压测确认设备凭据、上游 session 与本地 Opus 编码器在该并发度下安全。增加并发数不等同于上游服务承诺支持该并发数。

## 状态与部署限制

调度器的内部状态为等待、运行、完成、失败、取消；这些状态不是客户端 API。任务完成、异常、取消和排队失败都会移除等待项或释放执行槽。

调度器仅存在于当前 Python 进程。使用 Uvicorn 多 worker、多个容器或多实例部署时，每个进程/实例都有独立队列和并发上限，**不能**提供全局并发上限、跨实例 FIFO、公平性或分布式互斥保证。当前第一阶段建议单 worker 部署；确有多 worker/多实例需求时，再基于实际拓扑评估 Redis/数据库协调，不提前引入分布式依赖。

## 验证

- `tests/test_scheduler.py` 覆盖 FIFO、公平交接、并发上限、队列满、排队超时、取消撤回和异常后的执行槽释放；`tests/test_scheduler_integration.py` 覆盖 HTTP 503/执行槽释放、WebSocket 排队缓冲与 commit、队列满拒绝及取消清理。