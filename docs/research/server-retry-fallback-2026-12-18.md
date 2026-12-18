# Issue #19 调研：服务端是否应该做重试兜底

- 调研日期：2026-12-18
- 关联 Issue：#19 `service discovery failure 重试不生效`
- 结论性质：基于本仓库当前 `main` 源码的静态审查 + Issue #19 实测现象 + 公开语音服务可靠性实践；未新增抓包或上游实测。
- 落地状态：L0 修复与 `retryable` 错误标志已由 PR #20 实现（2026-12-18）；L2 客户端重试待调用方实现。

---

## 1. 结论摘要

**应该做，但要先纠正方向。** 当前问题的本质不是"服务端缺少重试"，而是 PR #17 已经加入的重试在实时流式路径上**几乎不会触发**。所以优先级应当是：

1. **先修既有兜底让它真正生效**（成本最低、收益最大，且不需要新协议）；
2. **再把服务端重试收紧为"有限兜底"**，而不是把它当作主防线；
3. **主防线仍应是客户端重试**——输入法客户端持有音频草稿、能自主决定何时重放，时效性和幂等性都更好控制。

一句话：**服务端值得做"有条件、有限度"的重试，但在流式场景下它不是银弹；先把已有但失效的重试修好，再谈增强。**

---

## 2. 现象（Issue #19）

- WebSocket 连接共试 4 次：2 次成功，2 次在约 **1.2 秒**后返回 `transcription.error`，错误为文档已记录的豆包网关瞬时错误 `service discovery failure`（rpc code 2 / `SessionFailed`，status_code 50700000）。
- 紧接着用新连接重试的两次都成功——符合"重连即恢复"的瞬时错误特征。
- 现象指向：SDK 内置的 `max_attempts=3` 重试没有兜住这个错误。

---

## 3. 现状：已有重试是怎么设计的

PR #17（`docs/research` 之前的 root-cause 修复）在 `doubaoime_asr/asr.py` 加了两处重试：

| 路径 | 函数 | 重放方式 |
| --- | --- | --- |
| 文件转录 | `DoubaoASR.transcribe_stream()` (209-255) | `opus_frames` 是完整列表，每次 attempt 重发全量 |
| 实时流 | `DoubaoASR.transcribe_realtime()` (327-375) | `_ReplayableAudioSource` 记录已消费 chunk，`can_replay` 时重放 |

触发重试的判断（两处等价）：

```python
if (resp.type == ERROR
    and not surfaced_output          # 未向调用方输出 partial/final
    and attempt + 1 < attempts
    and source.can_replay            # 仅实时路径
    and _is_transient_upstream_error(resp)):
    retry_needed = True
```

其中 `_is_transient_upstream_error`（934-938）只匹配错误文本包含 `"service discovery failure"`。

---

## 4. 根因分析：为什么没兜住

### 根因 A（主因）：初始化阶段错误走异常路径，绕过整个重试循环

`_initialize_session()`（548-572）在 StartTask / StartSession 收到 ERROR 时是 **`raise ASRError(...)`**（559、570 行），而不是 `yield ERROR`。

`transcribe_realtime` / `transcribe_stream` 的重试判定只写在 `async for resp in stream:` 循环体内部。**`raise ASRError` 会直接穿透这个循环、穿透 `for attempt` 循环、穿透整个函数**，被 `engine._run()` 的 `except Exception` 捕获后转成 `EngineEventType.ERROR`。

结果：**只要瞬时错误发生在建连 / StartTask / StartSession 阶段，重试代码一行都执行不到。**

Issue #19 中"约 1.2 秒即失败"高度符合初始化阶段时序（建连 → StartTask → StartSession → 网关 RPC 失败）。这与 memory 中记录的"网关在后端 RPC 阶段偶发返回 SessionFailed"一致——StartSession 的 RPC 响应正是该错误的最常见落点。

> 注意：`_transcribe_realtime_once` 里 `except BaseException: _finish_task_if_needed(); raise`（393-395）只是清理后重新抛出，并不会把它转成可判定的 ERROR 响应。

### 根因 B（次因，流式特有）：`can_replay` / `surfaced_output` 让识别阶段的错误也难重试

即使瞬时错误发生在识别阶段（以 `yield ERROR` 形式返回，走得到重试判定），实时路径还要求：

- `not surfaced_output`：一旦输出过 VAD_START / PARTIAL / FINAL 就不再重试（这是合理的防重复）；
- `source.can_replay`：`_ReplayableAudioSource.can_replay`（150-151）要求 `_exhausted and not _overflowed and bool(_chunks)`，即**音频源必须已被完整消费过一次**。

在实时流式场景中，客户端边说边发，上游错误常在音频尚未发完、源尚未耗尽时到达，此时 `can_replay=False`，重试被跳过。这就是 Issue 作者所说"服务端并没有保存之前的语音流"的技术含义——更准确地说：**保存是有的，但重放条件在流式时序下几乎不成立**。

### 根因 C（健壮性隐患）：瞬时错误判定只认单一文本

`_TRANSIENT_UPSTREAM_ERROR_HINTS = ("service discovery failure",)` 只匹配这一串英文文本。若网关返回 `rpc code 2`、`status 50700000` 而不含该词，或返回其它表述/本地化文本，就匹配不到。判定应结合结构化信号（消息类型 `SessionFailed`/`TaskFailed`、错误码）而非单一字符串。

### 为什么 HTTP 文件转录受影响小

`transcribe_stream` 每次 attempt 用完整的 `opus_frames` 重发，无 `can_replay` 限制；且文件转录音频通常一次性快速发完，错误更可能落在 already-yielded ERROR 路径上。但**根因 A 对文件转录同样存在**：初始化阶段的瞬时错误依然会绕过重试。

---

## 5. 是否应该做服务端重试：权衡

| 维度 | 支持做 | 反对/约束 |
| --- | --- | --- |
| 错误率 | 实测约 25%–50%，且重连即恢复，重试命中率高 | — |
| 调用方体验 | 对输入法客户端透明，无需改协议 | 客户端自己重试更可控（见下） |
| 时效性 | 重试仅 1–2 次、退避 0.5s 级 | 流式重试要重放整段音频，端到端延迟可能翻倍；语音场景对延迟敏感 |
| 音频可用性 | handler 已有 `SpooledTemporaryFile`，SDK 有 `_ReplayableAudioSource` | 当前缓冲不完整/条件苛刻，需改造才能可靠重放 |
| 幂等/重复 | 限制在"无任何输出前"重试即可保证文本不重复 | 一旦输出过 partial/final 就绝不能重试 |
| 上游性质 | 均为同一代理服务，重连成本低 | 非官方 API，重试策略不可依赖官方 SLA |

**判断：** 服务端重试的收益明确，但流式场景的时效性与重复风险要求它必须是"有限、受约束"的；因此定位为兜底，而非主防线。

---

## 6. 实施方案（分层）

### L0 — 先修既有兜底（强烈建议先做，改动最小）

1. **把初始化阶段的 ASRError 纳入可重试判定**：在 `transcribe_stream` / `transcribe_realtime` 的 `for attempt` 内、`async for` 外层捕获 `ASRError`，用同一个 `_is_transient` 判定，命中且未输出时重试，而非直接抛出。
2. **扩展瞬时错误判定**：结合结构化信号——消息类型 `SessionFailed`/`TaskFailed`、`status_code 50700000`、`rpc code 2`、错误文本关键字，做成一个 `is_transient_asr_error()` 工具函数，HTTP/WS 两处共用。
3. **放宽实时路径的 `can_replay` 滥用**：允许在瞬时错误且无输出时，先驱动源到耗尽（等待客户端 commit）再重放；麦克风无限流需用 `AUDIO_IDLE_TIMEOUT` 兜底，超时则放弃重试并上报。

完成 L0 后，Issue #19 描述的场景（初始化阶段 `SessionFailed`）应能被现有 `max_attempts=3` 自动兜住。

### L1 — 服务端有限兜底（handler 层，可选增强）

若 L0 后仍有识别阶段漏网，可在 `websocket_api.py::run_utterance()` 外包一层重试：

- **全程缓冲音频**：把 `buffered_audio_source()` 消费到的每个 chunk 同步写入 `spool`（当前 spool 只记录排队期音频），使 handler 握有完整 utterance，重放不依赖 SDK 的 `can_replay`。
- **重试边界**：仅瞬时错误；仅在**未发送任何 `transcription.partial` / `transcription.final`** 前；最多 1–2 次；指数退避 + 随机抖动；总耗时预算（如 3–5 秒）；重试期间持续占用 scheduler slot，需在 `finally` 释放。
- **可观测**：发送 `transcription.error` 时带 `retryable` 标志；服务端记录重试次数、错误码、最终成功率，便于确认兜底命中率。

### L2 — 客户端重试（主防线，建议并行推动）

- 客户端收到带 `retryable=true` 的 `transcription.error` 时，用缓存的音频草稿以新连接重发一次。
- 客户端天然知道 utterance 边界和已播报内容，能精确控制幂等与时效。
- 这也是 Issue 作者倾向的方案，应作为长期主防线。

### 重试纪律（通用）

- 退避：`base * 2**attempt + jitter`，避免重试风暴。
- 总闸：最大次数 + 总耗时预算，超限走降级（上报 `retryable` 让客户端接手），不让请求悬挂。
- 幂等：`request_id` / utterance_id 保持稳定，避免重复文本。
- 可观测：记录 `task_id`、错误码、重试次数、耗时，按小时看成功率。

---

## 7. 建议的最小改动清单（按优先级）

| 优先级 | 改动 | 位置 |
| --- | --- | --- |
| P0 | 初始化阶段 `ASRError` 纳入重试判定 | `asr.py` `transcribe_stream` / `transcribe_realtime` |
| P0 | 统一 `is_transient_asr_error()`（消息类型 + 错误码 + 文本） | `asr.py`，engine/handler 共用 |
| P1 | 实时路径瞬时错误时驱动源耗尽后再重放 | `asr.py::transcribe_realtime`、`_ReplayableAudioSource` |
| P1 | handler 全程缓冲音频到 spool，`transcription.error` 带 `retryable` | `websocket_api.py::run_utterance` |
| P2 | 客户端按 `retryable` 做一次重连重试 | 输入法客户端 / `examples/realtime_ws_client.py` |

---

## 8. 验证方式

1. **单元测试**：mock 一个在 `_initialize_session` 阶段首次返回 `SessionFailed`、第二次成功的客户端，断言 `transcribe_stream` / `transcribe_realtime` 各只产生一次成功结果且 retry 计数为 1。
2. **回归**：覆盖"输出过 partial 后发生瞬时错误→不得重试"与"非瞬时错误（如 4xx/参数错误）→不得重试"。
3. **真实上游**：用同一凭据重复 N 次短音频，统计修复前后的成功率与 P95 延迟；确认重试命中时文本不重复。
4. **调度器**：验证重试期间 slot 只在 `finally` 释放一次，无泄漏、无双重释放。

---

## 9. 风险与未决项

- 非官方 API：重试策略不能假设上游有官方幂等保证；`request_id` 是否真正幂等需实测。
- 时效性：流式重放整段音频可能把延迟推高到不可接受，需用总耗时预算兜底，必要时放弃服务端重试转交客户端。
- 缓冲上限：25 MiB / utterance 上限与 `AUDIO_IDLE_TIMEOUT` 决定了"能否等来重放"，长语音或持续麦克风流可能始终不可重放。
- 未做新抓包/上游实测：根因 A 的时序判断基于 Issue 的 1.2s 现象与源码路径推断，建议用一次带日志的真实复现确认错误确实落在初始化阶段。
