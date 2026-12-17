# 豆包 ASR 服务改造调研报告

- 调研日期：2026-12-17
- 目标：以 `uf-hy/doubaoime-asr` 为基础，兼容 faster-whisper / OpenAI 风格文件转录 API，同时提供实时 WebSocket 流式识别、中间结果和最终结果。
- 结论性质：基于公开 README、API 文档和关键源码静态检查；没有在本地部署环境完成端到端音频实测。

## 执行摘要

推荐路线：保留 `uf-hy/doubaoime-asr` 作为第一阶段识别引擎，独立重构 API / WebSocket / 队列层；参考 FreeASR 的 HTTP 参数与响应格式，参考 Doubao Voice Studio 的任务队列、持久化 Job、ASR 独占槽位和 WebSocket 事件设计。不要把 `nomoat/free-asr` 的 Python `transcribe_doubao()` 当作真正实时双向流实现。

关键风险：
1. HTTP `/v1/audio/transcriptions` 的 model/language 未真正作用于底层；SRT/VTT/verbose_json 的 segments 为空；prompt、temperature、timestamp_granularities 未支持；上传文件一次性读入内存。
2. WebSocket `/v1/realtime` 存在采样率默认 24k 与底层默认 16k 不一致风险；commit 可能终止 producer/session，导致同一连接多轮 commit 不可用；interim 文本修订不支持 correction/replace。
3. `nomoat/free-asr` Python callback partial 在完整音频上传后才回传，不是真正双向实时流。
4. `FUKANFENG/doubao-voice-studio` 的队列/JobManager/ASR 独占槽位值得借鉴，但其上游协议与 Doubao IME 不同，不能直接复用 SDK。
5. 静态审查，没有本地端到端测试；相关仓库许可需核实，谨慎复制代码。

## 项目分析

### uf-hy/doubaoime-asr
仓库：https://github.com/uf-hy/doubaoime-asr

已有能力：`POST /v1/audio/transcriptions`、`WS /v1/realtime`、转写会话创建端点，以及底层 `transcribe_realtime(audio_source)`。当前服务端包括 HTTP 文件识别与实时事件映射。

HTTP 缺口：
- `await file.read()` 一次性读入完整文件。
- `text` 和默认 JSON 有基本输出；SRT/VTT/verbose_json 当前没有真实字幕/segments。
- model/language 被接收但未实际传入底层；prompt、temperature、timestamp_granularities 未实现。
- 建议 FFmpeg 标准化输入，统一内部 TranscriptionResult，再渲染各 response_format；大文件分块落盘；不支持的参数应明确声明，不能静默伪兼容。

WebSocket 缺口：
- server 默认 input_rate=24000，而 SDK ASRConfig.sample_rate 默认 16000；未见明确重采样链路。建议统一 16 kHz mono PCM16，或显式重采样并同步配置。
- commit 向 audio_queue 放入 None，producer 结束，底层音频迭代器结束并发送 FinishSession；同一 WS 后续 append 可能没有消费者。明确持续 VAD 流或每个 commit 建独立底层 session，并增加同一连接两轮 commit 测试。
- interim 仅在新文本以旧文本为前缀时发送后缀；ASR 回改前文时没有 replace/correction 事件。建议使用 partial snapshot 或带 offset 的 replace 事件。
- 当前是 OpenAI Realtime 风格的部分兼容，不应宣称完整 Realtime API 兼容。

### nomoat/free-asr
仓库：https://github.com/nomoat/free-asr

适合作为 Doubao IME 协议、Protobuf、设备认证和结果解析参考。其 Python `transcribe_doubao(pcm_bytes, on_partial=...)` 接收完整 PCM，先发送全部 chunk 和 FinishSession，再读取响应并触发 callback；不是边上传边回传的真正实时双向流。其 PCM / Opus 帧层与 uf-hy SDK 不能假定完全一致。

### WEIFENG2333/FreeASR
仓库：https://github.com/WEIFENG2333/FreeASR

适合作为 HTTP/OpenAI Audio Transcriptions API 形态参考：上传格式、text/json/verbose_json/srt/vtt、FFmpeg 预处理。其 README 也列出 model 接受但忽略、language 未使用、prompt/temperature/timestamp_granularities 不支持等兼容边界。

### FUKANFENG/doubao-voice-studio
仓库：https://github.com/FUKANFENG/doubao-voice-studio

值得借鉴的是代理层模式、ASR 独占槽位、FIFO Job 队列、持久化任务、取消/恢复、分段重试与进度保存。其上游 Samantha WebSocket 使用 Cookie 登录态、PCM 二进制帧和 JSON 事件；uf-hy 使用 Doubao IME 设备注册/token、PCM→Opus、Protobuf，因此不能直接复用其上游 ASR 转发器或 SDK。进程内 asyncio.Lock 不适用于多 worker/多实例，需要分布式协调。

## 推荐目标架构

客户端：
- POST /v1/audio/transcriptions → 上传文件 → FFmpeg 标准化 → ASR 文件识别 → OpenAI 风格响应
- WS /v1/realtime → PCM chunk → 实时 ASR adapter → partial/final/error

API 层负责 HTTP 参数/鉴权/格式、WS 会话与事件映射、可选 Job API、调度与限流。Engine adapter 暴露 `transcribe_file(...)` 和 `transcribe_stream(pcm_async_iterator)`，统一输出 partial snapshot、final utterance、session_finished、error。

## 优先级

### P0：正确性
1. 固定并验证音频格式，建议 16 kHz mono PCM16；明确输入契约，服务端负责转码。
2. 修复 commit 终止音频源的问题，增加同一 WS 多轮测试。
3. 测试 VAD、interim、final、静音、短帧、尾帧、断线和上游错误。
4. HTTP 真正支持声明的响应格式，尤其 SRT/VTT/verbose_json。

### P1：接口兼容
1. 明确 file/model/language/response_format；model 校验固定模型，language 真正传入或明确不支持。
2. prompt/temperature 先确认底层能力，无支持则明确不支持。
3. 生成真实 segments/timestamps；无法提供时明确限制。
4. API Key、速率限制、上传大小限制、临时文件清理和统一错误格式。

### P2：生产化
1. JobManager、持久化、幂等 request_id、取消和恢复。
2. 实时流与文件任务共用调度器，定义公平策略和优先级。
3. 多 worker/实例采用 Redis/数据库队列与分布式锁。
4. Docker、健康检查、指标、结构化日志和自动化回归测试。

## 风险与许可

涉及非官方上游接口，域名、认证、协议和限流策略可能变化。相关仓库 SPDX/license 元数据不完整；核实许可和授权前建议只借鉴协议与架构，不直接复制代码。以上为静态审查，必须补充真实音频、长连接、并发、限流和恢复测试。

## 资料来源
- uf-hy/doubaoime-asr: https://github.com/uf-hy/doubaoime-asr
- nomoat/free-asr: https://github.com/nomoat/free-asr
- WEIFENG2333/FreeASR: https://github.com/WEIFENG2333/FreeASR
- FUKANFENG/doubao-voice-studio: https://github.com/FUKANFENG/doubao-voice-studio

原始调研文件会话路径：`/mnt/data/doubao_asr_research_2026-12-17.md`
