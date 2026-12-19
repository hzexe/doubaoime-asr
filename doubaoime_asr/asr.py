from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass, field
from enum import Enum, auto
import json
import logging
from pathlib import Path
import time
from typing import AsyncIterator, Callable, List, Optional, Union
import uuid
from pydantic import BaseModel, Field
import websockets
from websockets import ClientConnection

from .config import ASRConfig, SessionConfig
from .audio import AudioEncoder
from .asr_pb2 import AsrRequest, AsrResponse as AsrResponsePb, FrameState

logger = logging.getLogger(__name__)

# PCM 音频数据的类型别名
AudioChunk = bytes


class ResponseType(Enum):
    """
    ASR 响应类型
    """
    TASK_STARTED = auto()
    SESSION_STARTED = auto()
    SESSION_FINISHED = auto()
    TASK_FINISHED = auto()
    VAD_START = auto()
    INTERIM_RESULT = auto()
    FINAL_RESULT = auto()
    HEARTBEAT = auto()
    ERROR = auto()
    UNKNOWN = auto()


@dataclass
class ASRWord:
    """单词级别的识别结果"""
    word: str
    start_time: float
    end_time: float


@dataclass
class OIDecodingInfo:
    """OI 解码信息"""
    oi_former_word_num: int = 0
    oi_latter_word_num: int = 0
    oi_words: Optional[List] = None


@dataclass
class ASRAlternative:
    """识别候选结果"""
    text: str
    start_time: float
    end_time: float
    words: List[ASRWord] = field(default_factory=list)
    semantic_related_to_prev: Optional[bool] = None
    oi_decoding_info: Optional[OIDecodingInfo] = None


@dataclass
class ASRResult:
    """单条识别结果"""
    text: str
    start_time: float
    end_time: float
    confidence: float = 0.0
    alternatives: List[ASRAlternative] = field(default_factory=list)
    is_interim: bool = True
    is_vad_finished: bool = False
    index: int = 0


@dataclass
class ASRExtra:
    """响应附加信息"""
    audio_duration: Optional[int] = None
    model_avg_rtf: Optional[float] = None
    model_send_first_response: Optional[int] = None
    speech_adaptation_version: Optional[str] = None
    model_total_process_time: Optional[int] = None
    packet_number: Optional[int] = None
    vad_start: Optional[bool] = None
    req_payload: Optional[dict] = None


@dataclass
class ASRResponse:
    """
    ASR 响应
    """
    type: ResponseType
    text: str = ""
    is_final: bool = False
    vad_start: bool = False
    vad_finished: bool = False
    packet_number: int = -1
    error_msg: str = ""
    status_code: Optional[int] = None
    raw_json: Optional[dict] = None
    results: List[ASRResult] = field(default_factory=list)
    extra: Optional[ASRExtra] = None


class ASRError(Exception):
    """
    ASR 错误
    """
    def __init__(self, message: str, response: Optional[ASRResponse] = None) -> None:
        super().__init__(message)
        self.response = response


class _SessionState(BaseModel):
    """
    ASR 会话状态
    """
    request_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    final_text: str = ""
    is_finished: bool = False
    task_started: bool = False
    session_started: bool = False
    finish_task_sent: bool = False
    finish_task_acknowledged: bool = False
    finish_task_ack_waited: bool = False
    error: Optional[ASRResponse] = None


class _ReplayableAudioSource:
    """Record a live audio iterator so a failed session can be replayed.

    Recording stops after ``max_bytes`` to keep long microphone sessions bounded;
    once overflowed the source is not replayable. A session that fails before
    the source is exhausted can be drained (waiting for the client to finish /
    commit) so the recorded prefix plus remaining chunks become one complete
    replayable utterance.
    """

    def __init__(self, source: AsyncIterator[AudioChunk], max_bytes: int = 25 * 1024 * 1024):
        self._iterator = source.__aiter__()
        self._chunks: List[bytes] = []
        self._recorded_bytes = 0
        self._max_bytes = max_bytes
        self._exhausted = False
        self._overflowed = False

    @property
    def can_replay(self) -> bool:
        return self._exhausted and not self._overflowed and bool(self._chunks)

    @property
    def overflowed(self) -> bool:
        return self._overflowed

    def _record(self, chunk: AudioChunk) -> None:
        if self._overflowed:
            return
        if self._recorded_bytes + len(chunk) > self._max_bytes:
            self._overflowed = True
            self._chunks.clear()
            return
        self._recorded_bytes += len(chunk)
        self._chunks.append(chunk)

    async def drain(self, timeout: Optional[float] = None) -> bool:
        """Consume remaining chunks until the source ends or ``timeout`` expires.

        Returns True when the source is exhausted and replayable afterwards.
        """
        async def consume() -> None:
            while not self._exhausted and not self._overflowed:
                try:
                    chunk = await self._iterator.__anext__()
                except StopAsyncIteration:
                    self._exhausted = True
                    break
                self._record(chunk)

        try:
            if timeout is None:
                await consume()
            else:
                await asyncio.wait_for(consume(), timeout=timeout)
        except asyncio.TimeoutError:
            return False
        return self.can_replay

    async def iter_from_start(self) -> AsyncIterator[AudioChunk]:
        for chunk in self._chunks:
            yield chunk
        while not self._exhausted:
            try:
                chunk = await self._iterator.__anext__()
            except StopAsyncIteration:
                self._exhausted = True
                break
            self._record(chunk)
            yield chunk

    async def aclose(self) -> None:
        close = getattr(self._iterator, "aclose", None)
        if close is not None:
            await close()


class DoubaoASR:
    """
    豆包输入法 ASR 客户端
    """
    def __init__(self, config: Optional[ASRConfig] = None):
        self.config = config
        self._encoder = AudioEncoder(self.config)
    
    async def __aenter__(self) -> DoubaoASR:
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        pass

    async def transcribe(self, audio: Union[str, Path, bytes], *, realtime = False, on_interim: Callable[[str], None] = None) -> str:
        """
        非流式语音识别

        :param audio: 音频文件路径或 PCM 字节数据
        :param on_interim: 可选的中间结果回调
        :return: 最终识别文本
        """
        final_parts: List[str] = []
        async for response in self.transcribe_stream(audio, realtime=realtime):
            if response.type == ResponseType.INTERIM_RESULT and on_interim:
                on_interim(response.text)
            elif response.type == ResponseType.FINAL_RESULT:
                final_parts.append(response.text or "")
            elif response.type == ResponseType.ERROR:
                raise ASRError(response.error_msg, response)
        return "".join(final_parts)
    
    async def transcribe_stream(self, audio: Union[str, Path, bytes], *, realtime: bool = False) -> AsyncIterator[ASRResponse]:
        """
        流式语音识别（完整音频）

        :param audio: 音频文件路径或 PCM 字节数据
        :param realtime: 是否按实时速度发送
        :return: ASR 响应流，包括中间结果和最终结果

        若上游在产出 FINAL_RESULT 之前返回可重试的瞬时错误（例如网关的
        ``service discovery failure``），会用新的上游连接重新发送整段音频。
        """
        if isinstance(audio, (str, Path)):
            pcm_data = self._encoder.convert_audio_to_pcm(
                audio, self.config.sample_rate, self.config.channels,
            )
        else:
            pcm_data = audio

        opus_frames = self._encoder.pcm_to_opus_frames(pcm_data)
        attempts = max(1, int(self.config.max_attempts))
        for attempt in range(attempts):
            surfaced_output = False
            retry_response: Optional[ASRResponse] = None
            logger.info("ASR stream attempt %d/%d starting", attempt + 1, attempts)
            stream = self._transcribe_stream_once(opus_frames, realtime=realtime)
            try:
                async for resp in stream:
                    if resp.type == ResponseType.ERROR:
                        transient = is_transient_upstream_error(resp)
                        logger.info(
                            "ASR stream attempt %d/%d: upstream ERROR transient=%s "
                            "surfaced=%s status=%s msg=%s",
                            attempt + 1, attempts, transient, surfaced_output,
                            resp.status_code, resp.error_msg,
                        )
                        if (
                            not surfaced_output
                            and attempt + 1 < attempts
                            and transient
                        ):
                            retry_response = resp
                            logger.info(
                                "ASR stream attempt %d/%d: retrying after transient ERROR",
                                attempt + 1, attempts,
                            )
                            break
                        logger.info(
                            "ASR stream attempt %d/%d: not retrying "
                            "(surfaced=%s, attempts_left=%d, transient=%s)",
                            attempt + 1, attempts, surfaced_output,
                            attempts - attempt - 1, transient,
                        )
                    if resp.type not in _NON_SURFACED_RESPONSE_TYPES:
                        surfaced_output = True
                    yield resp
            except ASRError as exc:
                # 会话初始化（StartTask / StartSession）失败走异常路径，
                # 同样纳入瞬时错误重试判定。
                transient = is_transient_asr_error(exc)
                logger.info(
                    "ASR stream attempt %d/%d: ASRError transient=%s surfaced=%s msg=%s",
                    attempt + 1, attempts, transient, surfaced_output, str(exc),
                )
                if (
                    not surfaced_output
                    and attempt + 1 < attempts
                    and transient
                ):
                    retry_response = exc.response or ASRResponse(
                        type=ResponseType.ERROR, error_msg=str(exc)
                    )
                    logger.info(
                        "ASR stream attempt %d/%d: retrying after transient ASRError",
                        attempt + 1, attempts,
                    )
                else:
                    logger.info(
                        "ASR stream attempt %d/%d: re-raising ASRError",
                        attempt + 1, attempts,
                    )
                    raise
            finally:
                await stream.aclose()
            if retry_response is None:
                return
            delay = self.config.retry_backoff * (attempt + 1)
            logger.info(
                "ASR stream attempt %d/%d: backoff %.2fs before retry",
                attempt + 1, attempts, delay,
            )
            await asyncio.sleep(delay)

    async def _transcribe_stream_once(
        self, opus_frames: List[bytes], *, realtime: bool = False
    ) -> AsyncIterator[ASRResponse]:
        state = _SessionState()

        try:
            async with websockets.connect(
                self.config.ws_url,
                additional_headers=self.config.headers,
                open_timeout=self.config.connect_timeout,
            ) as ws:
                # 初始化会话
                try:
                    async for resp in self._initialize_session(ws, state):
                        yield resp
                except BaseException:
                    await self._finish_task_if_needed(ws, state)
                    raise

                # 响应队列
                response_queue: asyncio.Queue[Optional[ASRResponse]] = asyncio.Queue()

                # 启动发送和接收任务
                send_task = asyncio.create_task(
                    self._send_audio(ws, opus_frames, state, realtime)
                )
                recv_task = asyncio.create_task(
                    self._receive_responses(ws, state, response_queue)
                )

                try:
                    # 从队列中获取服务器响应
                    while True:
                        try:
                            resp = await asyncio.wait_for(
                                response_queue.get(),
                                timeout=self.config.recv_timeout,
                            )
                            if resp is None: # 结束标记
                                break

                            # 心跳包仅用于重置超时，不转发给用户
                            if resp.type == ResponseType.HEARTBEAT:
                                continue

                            yield resp
                            if resp.type == ResponseType.ERROR:
                                break

                        except asyncio.TimeoutError:
                            if not send_task.done():
                                continue
                            break

                    if not send_task.done():
                        send_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await send_task
                finally:
                    send_task.cancel()
                    recv_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await send_task
                    with contextlib.suppress(asyncio.CancelledError):
                        await recv_task
                    await self._finish_task_if_needed(ws, state)

        except websockets.exceptions.WebSocketException as e:
            raise ASRError(f"WebSocket 错误: {e}") from e

    async def transcribe_realtime(
        self,
        audio_source: AsyncIterator[AudioChunk],
    ) -> AsyncIterator[ASRResponse]:
        """
        实时流式语音识别（支持麦克风等持续音频源）

        :param audio_source: PCM 音频数据的异步迭代器
            - 每个 chunk 应为 16-bit PCM 数据
            - 采样率和声道数应与 config 中配置一致
            - 迭代器结束时会自动发送 FinishSession
        :return: ASR 响应流

        若音频源已经完整读取、尚未产出 FINAL_RESULT 时上游返回可重试的瞬时错误
        （如 ``service discovery failure``），会使用已录下的 PCM 以新连接重试。
        """
        source = _ReplayableAudioSource(audio_source)
        attempts = max(1, int(self.config.max_attempts))
        try:
            for attempt in range(attempts):
                surfaced_output = False
                retry_response: Optional[ASRResponse] = None
                logger.info(
                    "ASR realtime attempt %d/%d starting (can_replay=%s)",
                    attempt + 1, attempts, source.can_replay,
                )
                stream = self._transcribe_realtime_once(source.iter_from_start())
                try:
                    async for resp in stream:
                        if resp.type == ResponseType.ERROR:
                            transient = is_transient_upstream_error(resp)
                            logger.info(
                                "ASR realtime attempt %d/%d: upstream ERROR transient=%s "
                                "surfaced=%s status=%s msg=%s",
                                attempt + 1, attempts, transient, surfaced_output,
                                resp.status_code, resp.error_msg,
                            )
                            if (
                                not surfaced_output
                                and attempt + 1 < attempts
                                and transient
                            ):
                                retry_response = resp
                                logger.info(
                                    "ASR realtime attempt %d/%d: retrying after transient ERROR",
                                    attempt + 1, attempts,
                                )
                                break
                            logger.info(
                                "ASR realtime attempt %d/%d: not retrying "
                                "(surfaced=%s, attempts_left=%d, transient=%s)",
                                attempt + 1, attempts, surfaced_output,
                                attempts - attempt - 1, transient,
                            )
                        if resp.type not in _NON_SURFACED_RESPONSE_TYPES:
                            surfaced_output = True
                        yield resp
                except ASRError as exc:
                    # 会话初始化（StartTask / StartSession）失败走异常路径，
                    # 同样纳入瞬时错误重试判定。
                    transient = is_transient_asr_error(exc)
                    logger.info(
                        "ASR realtime attempt %d/%d: ASRError transient=%s surfaced=%s "
                        "status=%s msg=%s",
                        attempt + 1, attempts, transient, surfaced_output,
                        (exc.response.status_code if exc.response else None), str(exc),
                    )
                    if (
                        not surfaced_output
                        and attempt + 1 < attempts
                        and transient
                    ):
                        retry_response = exc.response or ASRResponse(
                            type=ResponseType.ERROR, error_msg=str(exc)
                        )
                        logger.info(
                            "ASR realtime attempt %d/%d: retrying after transient ASRError",
                            attempt + 1, attempts,
                        )
                    else:
                        logger.info(
                            "ASR realtime attempt %d/%d: re-raising ASRError",
                            attempt + 1, attempts,
                        )
                        raise
                finally:
                    await stream.aclose()
                if retry_response is None:
                    logger.info(
                        "ASR realtime attempt %d/%d: no retry response, finishing",
                        attempt + 1, attempts,
                    )
                    return
                if not source.can_replay:
                    # 瞬时错误可能在客户端还在说话（音频源未结束）时到达：
                    # 继续把剩余音频读入重放缓冲，等客户端 commit 后用完整 PCM 重试。
                    logger.info(
                        "ASR realtime attempt %d/%d: draining source for replay "
                        "(timeout=%.2fs)",
                        attempt + 1, attempts, self.config.retry_drain_timeout,
                    )
                    drained = await source.drain(timeout=self.config.retry_drain_timeout)
                    logger.info(
                        "ASR realtime attempt %d/%d: drain result=%s can_replay=%s "
                        "overflowed=%s",
                        attempt + 1, attempts, drained, source.can_replay,
                        source.overflowed,
                    )
                    if not drained:
                        logger.warning(
                            "ASR realtime attempt %d/%d: giving up retry — "
                            "source did not finish within drain timeout",
                            attempt + 1, attempts,
                        )
                        yield retry_response
                        return
                delay = self.config.retry_backoff * (attempt + 1)
                logger.info(
                    "ASR realtime attempt %d/%d: backoff %.2fs before replay retry",
                    attempt + 1, attempts, delay,
                )
                await asyncio.sleep(delay)
        finally:
            await source.aclose()

    async def _transcribe_realtime_once(
        self,
        audio_source: AsyncIterator[AudioChunk],
    ) -> AsyncIterator[ASRResponse]:
        state = _SessionState()

        try:
            async with websockets.connect(
                self.config.ws_url,
                additional_headers=self.config.headers,
                open_timeout=self.config.connect_timeout,
            ) as ws:
                # 初始化会话
                try:
                    async for resp in self._initialize_session(ws, state):
                        yield resp
                except BaseException:
                    await self._finish_task_if_needed(ws, state)
                    raise

                # 响应队列
                response_queue: asyncio.Queue[Optional[ASRResponse]] = asyncio.Queue()

                # 启动发送和接收任务
                send_task = asyncio.create_task(
                    self._send_audio_realtime(ws, audio_source, state)
                )
                recv_task = asyncio.create_task(
                    self._receive_responses(ws, state, response_queue)
                )

                try:
                    # 实时模式不使用超时，依靠 WebSocket 层检测断开
                    while True:
                        resp = await response_queue.get()
                        if resp is None:
                            break

                        if resp.type == ResponseType.HEARTBEAT:
                            continue

                        yield resp
                        if resp.type == ResponseType.ERROR:
                            break

                    # The upstream may close before the client-side audio iterator ends.
                    # Cancel the producer instead of waiting indefinitely for more PCM.
                    if not send_task.done():
                        send_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await send_task
                finally:
                    send_task.cancel()
                    recv_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await send_task
                    with contextlib.suppress(asyncio.CancelledError):
                        await recv_task
                    await self._finish_task_if_needed(ws, state)
        except websockets.exceptions.WebSocketException as e:
            raise ASRError(f"WebSocket 错误: {e}") from e

    async def _send_audio_realtime(
        self,
        ws: ClientConnection,
        audio_source: AsyncIterator[AudioChunk],
        state: _SessionState,
    ):
        """Encode PCM chunks and pace burst input to the configured audio clock."""
        frame_index = 0
        pcm_buffer = b""
        loop = asyncio.get_running_loop()
        stream_started_at: float | None = None
        timestamp_ms = 0

        samples_per_frame = (
            self.config.sample_rate * self.config.frame_duration_ms // 1000
        )
        bytes_per_frame = samples_per_frame * 2  # 16-bit
        frame_interval = self.config.frame_duration_ms / 1000.0

        async def send_frame(pcm_frame: bytes, frame_state: FrameState) -> None:
            nonlocal frame_index, stream_started_at, timestamp_ms
            if stream_started_at is None:
                stream_started_at = loop.time()
                timestamp_ms = int(time.time() * 1000)

            # Microphone sources naturally arrive in real time. If a client or
            # scheduler replays buffered PCM in a burst, pace frames against the
            # audio clock instead of overwhelming the upstream ASR service.
            target_send_at = stream_started_at + frame_index * frame_interval
            delay = target_send_at - loop.time()
            if delay > 0:
                await asyncio.sleep(delay)

            opus_frame = self._encoder.encoder.encode(pcm_frame, samples_per_frame)
            msg = _build_asr_request(
                opus_frame,
                state.request_id,
                frame_state,
                timestamp_ms + frame_index * self.config.frame_duration_ms,
            )
            await ws.send(msg)
            frame_index += 1

        async for chunk in audio_source:
            if state.is_finished:
                break
            if len(chunk) % 2:
                raise ValueError("PCM16 audio chunks must contain an even number of bytes")

            pcm_buffer += chunk
            while len(pcm_buffer) >= bytes_per_frame and not state.is_finished:
                pcm_frame = pcm_buffer[:bytes_per_frame]
                pcm_buffer = pcm_buffer[bytes_per_frame:]
                frame_state = (
                    FrameState.FRAME_STATE_FIRST
                    if frame_index == 0
                    else FrameState.FRAME_STATE_MIDDLE
                )
                await send_frame(pcm_frame, frame_state)

        if pcm_buffer and not state.is_finished:
            # Pad a short tail to one complete Opus frame.
            pcm_buffer += b"\x00" * (bytes_per_frame - len(pcm_buffer))
            await send_frame(pcm_buffer, FrameState.FRAME_STATE_LAST)
        elif frame_index > 0 and not state.is_finished:
            # Mark an exact frame boundary with one terminal silence frame.
            await send_frame(
                b"\x00" * bytes_per_frame, FrameState.FRAME_STATE_LAST
            )

        if not state.is_finished:
            await ws.send(_build_finish_session(state.request_id, self.config.get_token()))

    async def _finish_task_if_needed(
        self, ws: ClientConnection, state: _SessionState, *, wait_for_ack: bool = True
    ) -> bool:
        """Best-effort release of an upstream task; never masks recognition results."""
        if not (state.task_started or state.session_started):
            return True
        if not state.finish_task_sent:
            try:
                await ws.send(_build_finish_task(state.request_id, self.config.get_token()))
            except Exception:
                # The peer may already have closed; cleanup must not mask the original result.
                return False
            state.finish_task_sent = True

        if state.finish_task_acknowledged:
            return True
        if not wait_for_ack:
            state.finish_task_ack_waited = True
            return True
        if state.finish_task_ack_waited:
            return False

        state.finish_task_ack_waited = True
        timeout = min(float(self.config.recv_timeout), 2.0)
        try:
            while True:
                response = await asyncio.wait_for(ws.recv(), timeout=timeout)
                parsed = _parse_response(response)
                if parsed.type == ResponseType.TASK_FINISHED:
                    state.finish_task_acknowledged = True
                    return True
                if parsed.type == ResponseType.ERROR:
                    return False
        except Exception:
            return False

    async def _initialize_session(self, ws: ClientConnection, state: _SessionState) -> AsyncIterator[ASRResponse]:
        """
        初始化 ASR 会话
        """
        token = self.config.get_token()

        # StartTask
        await ws.send(_build_start_task(state.request_id, token))
        resp = await ws.recv()
        parsed = _parse_response(resp)
        if parsed.type == ResponseType.ERROR:
            raise ASRError(f'StartTask 失败：{parsed.error_msg}', parsed)
        state.task_started = True
        yield parsed

        # StartSession
        await ws.send(
            _build_start_session(state.request_id, token, self.config.session_config())
        )
        resp = await ws.recv()
        parsed = _parse_response(resp)
        if parsed.type == ResponseType.ERROR:
            raise ASRError(f'StartSession 失败：{parsed.error_msg}', parsed)
        state.session_started = True
        yield parsed

    async def _send_audio(
        self,
        ws: ClientConnection,
        opus_frames: List[bytes],
        state: _SessionState,
        realtime: bool,
    ):
        """
        发送音频帧
        """
        timestamp_ms = int(time.time() * 1000)
        frame_interval = self.config.frame_duration_ms / 1000.0

        for i, opus_frame in enumerate(opus_frames):
            if state.is_finished:
                break

            if i == 0:
                frame_state = FrameState.FRAME_STATE_FIRST
            elif i == len(opus_frames) - 1:
                frame_state = FrameState.FRAME_STATE_LAST
            else:
                frame_state = FrameState.FRAME_STATE_MIDDLE
            
            msg = _build_asr_request(
                opus_frame,
                state.request_id,
                frame_state,
                timestamp_ms + i * self.config.frame_duration_ms,
            )
            await ws.send(msg)

            if realtime:
                await asyncio.sleep(frame_interval)
        
        # FinishSession
        await ws.send(_build_finish_session(state.request_id, self.config.get_token()))
    
    async def _receive_responses(
        self,
        ws: ClientConnection,
        state: _SessionState,
        queue: asyncio.Queue[Optional[ASRResponse]],
    ):
        """
        接受响应并放入队列

        上游会在 VAD 边界输出多段 FINAL_RESULT（每段文本互不包含），
        并在最后给出 SessionFinished。收到 SessionFinished 后发送 FinishTask
        释放云端 task；短时间等待 TaskFinished 确认，但不会因缺少确认而丢弃
        已完成的识别结果，也不会吞掉期间到达的 FINAL_RESULT。
        """
        pending_session_finished: Optional[ASRResponse] = None
        waiting_task_finished = False
        ack_timeout = min(float(self.config.recv_timeout), 2.0)
        try:
            while not state.is_finished:
                if waiting_task_finished:
                    try:
                        response = await asyncio.wait_for(ws.recv(), timeout=ack_timeout)
                    except asyncio.TimeoutError:
                        # 识别已完成、FinishTask 已尽力发出；确认缺失不等同于识别失败。
                        state.is_finished = True
                        state.finish_task_ack_waited = True
                        break
                else:
                    response = await ws.recv()
                resp = _parse_response(response)

                if resp.type == ResponseType.ERROR:
                    state.error = resp
                    await self._finish_task_if_needed(ws, state, wait_for_ack=False)
                    state.is_finished = True
                    await queue.put(resp)
                    break
                elif resp.type == ResponseType.HEARTBEAT:
                    # 心跳包也放入队列，用于重置超时计时器
                    await queue.put(resp)
                elif resp.type == ResponseType.FINAL_RESULT:
                    # 每段 VAD 结果独立累加；每个事件仍作为一段 final 透传给调用方。
                    state.final_text += resp.text or ""
                    await queue.put(resp)
                elif resp.type == ResponseType.SESSION_FINISHED:
                    # FinishSession only closes the utterance. The upstream task
                    # must also be explicitly released or it can retain a device
                    # concurrency slot until server-side timeout cleanup.
                    if not state.finish_task_sent:
                        await self._finish_task_if_needed(ws, state, wait_for_ack=False)
                    if pending_session_finished is None:
                        pending_session_finished = resp
                    waiting_task_finished = True
                elif resp.type == ResponseType.TASK_FINISHED:
                    state.finish_task_acknowledged = True
                    state.finish_task_ack_waited = True
                    state.is_finished = True
                    await queue.put(
                        pending_session_finished
                        or ASRResponse(type=ResponseType.SESSION_FINISHED)
                    )
                    break
                else:
                    await queue.put(resp)

            if (
                pending_session_finished is not None
                and not state.finish_task_acknowledged
                and state.error is None
            ):
                # TaskFinished 确认超时：仍报告会话已完成，结果不受影响。
                await queue.put(pending_session_finished)
        except websockets.exceptions.ConnectionClosed:
            state.is_finished = True
            if (
                pending_session_finished is not None
                and not state.finish_task_acknowledged
                and state.error is None
            ):
                await queue.put(pending_session_finished)
        finally:
            # 结束信号
            await queue.put(None)


    
def _build_start_task(request_id: str, token: str) -> bytes:
    """构建 StartTask 消息 pb 数据"""
    request = AsrRequest()
    request.token = token
    request.service_name = "ASR"
    request.method_name = "StartTask"
    request.request_id = request_id
    return request.SerializeToString()


def _build_start_session(request_id: str, token: str, config: SessionConfig) -> bytes:
    """构建 StartSession 消息 pb 数据"""
    request = AsrRequest()
    request.token = token
    request.service_name = "ASR"
    request.method_name = "StartSession"
    request.request_id = request_id
    request.payload = config.model_dump_json()
    return request.SerializeToString()


def _build_finish_session(request_id: str, token: str) -> bytes:
    """构建 FinishSession 消息 pb 数据"""
    request = AsrRequest()
    request.token = token
    request.service_name = "ASR"
    request.method_name = "FinishSession"
    request.request_id = request_id
    return request.SerializeToString()


def _build_finish_task(request_id: str, token: str) -> bytes:
    """Build FinishTask to release the server-side ASR task and quota."""
    request = AsrRequest()
    request.token = token
    request.service_name = "ASR"
    request.method_name = "FinishTask"
    request.request_id = request_id
    return request.SerializeToString()


def _build_asr_request(
    audio_data: bytes,
    request_id: str,
    frame_state: FrameState,
    timestamp_ms: int,
) -> bytes:
    request = AsrRequest()
    metadata = json.dumps({"extra": {}, "timestamp_ms": timestamp_ms})

    request.service_name = "ASR"
    request.method_name = "TaskRequest"
    request.payload = metadata
    request.audio_data = audio_data
    request.request_id = request_id
    request.frame_state = frame_state
    return request.SerializeToString()



def _parse_word(data: dict) -> ASRWord:
    """解析单词数据"""
    return ASRWord(
        word=data.get("word", ""),
        start_time=data.get("start_time", 0.0),
        end_time=data.get("end_time", 0.0),
    )


def _parse_oi_decoding_info(data: Optional[dict]) -> Optional[OIDecodingInfo]:
    """解析 OI 解码信息"""
    if data is None:
        return None
    return OIDecodingInfo(
        oi_former_word_num=data.get("oi_former_word_num", 0),
        oi_latter_word_num=data.get("oi_latter_word_num", 0),
        oi_words=data.get("oi_words"),
    )


def _parse_alternative(data: dict) -> ASRAlternative:
    """解析候选结果"""
    words = [_parse_word(w) for w in data.get("words", [])]
    return ASRAlternative(
        text=data.get("text", ""),
        start_time=data.get("start_time", 0.0),
        end_time=data.get("end_time", 0.0),
        words=words,
        semantic_related_to_prev=data.get("semantic_related_to_prev"),
        oi_decoding_info=_parse_oi_decoding_info(data.get("oi_decoding_info")),
    )


def _parse_result(data: dict) -> ASRResult:
    """解析单条识别结果"""
    alternatives = [_parse_alternative(a) for a in data.get("alternatives", [])]
    return ASRResult(
        text=data.get("text", ""),
        start_time=data.get("start_time", 0.0),
        end_time=data.get("end_time", 0.0),
        confidence=data.get("confidence", 0.0),
        alternatives=alternatives,
        is_interim=data.get("is_interim", True),
        is_vad_finished=data.get("is_vad_finished", False),
        index=data.get("index", 0),
    )


def _parse_extra(data: dict) -> ASRExtra:
    """解析附加信息"""
    return ASRExtra(
        audio_duration=data.get("audio_duration"),
        model_avg_rtf=data.get("model_avg_rtf"),
        model_send_first_response=data.get("model_send_first_response"),
        speech_adaptation_version=data.get("speech_adaptation_version"),
        model_total_process_time=data.get("model_total_process_time"),
        packet_number=data.get("packet_number"),
        vad_start=data.get("vad_start"),
        req_payload=data.get("req_payload"),
    )


def _parse_response(data: bytes) -> ASRResponse:
    """解析 ASR 响应 (使用 protobuf)"""
    pb = AsrResponsePb()
    pb.ParseFromString(data)

    message_type = pb.message_type
    result_json = pb.result_json  # 字段 7: 识别结果 JSON
    status_message = pb.status_message  # 字段 6: 状态消息

    # 根据 message_type 判断响应类型
    if message_type == "TaskStarted":
        return ASRResponse(type=ResponseType.TASK_STARTED)

    if message_type == "SessionStarted":
        return ASRResponse(type=ResponseType.SESSION_STARTED)

    if message_type == "SessionFinished":
        return ASRResponse(type=ResponseType.SESSION_FINISHED)

    if message_type == "TaskFinished":
        return ASRResponse(type=ResponseType.TASK_FINISHED)

    if message_type in ("TaskFailed", "SessionFailed"):
        return ASRResponse(
            type=ResponseType.ERROR,
            error_msg=status_message,
            status_code=pb.status_code,
        )

    # 识别结果在 result_json 字段（字段 7）
    if not result_json:
        return ASRResponse(type=ResponseType.UNKNOWN)

    try:
        json_data = json.loads(result_json)
    except json.JSONDecodeError:
        return ASRResponse(type=ResponseType.UNKNOWN)

    results_raw = json_data.get("results")
    extra_raw = json_data.get("extra", {})

    # 解析为强类型
    parsed_extra = _parse_extra(extra_raw)

    # 无 results，可能是心跳包
    if results_raw is None:
        return ASRResponse(
            type=ResponseType.HEARTBEAT,
            packet_number=extra_raw.get("packet_number", -1),
            raw_json=json_data,
            extra=parsed_extra,
        )

    # 解析 results
    parsed_results = [_parse_result(r) for r in results_raw]

    # VAD 开始
    if extra_raw.get("vad_start"):
        return ASRResponse(
            type=ResponseType.VAD_START,
            vad_start=True,
            raw_json=json_data,
            results=parsed_results,
            extra=parsed_extra,
        )

    # 解析识别结果
    # 主文本取 results[0]（带标点/格式化的主结果）。两遍/三遍识别时后续
    # results 可能是未格式化的备选流文本，不能用它覆盖主文本（与参考实现一致）。
    text = ""
    if results_raw and isinstance(results_raw[0], dict):
        text = results_raw[0].get("text") or ""
    if not text:
        for r in results_raw:
            if isinstance(r, dict) and r.get("text"):
                text = r["text"]
                break
    is_interim = True
    vad_finished = False
    nonstream_result = False

    for r in results_raw:
        if not isinstance(r, dict):
            continue
        if r.get("is_interim") is False:
            is_interim = False
        if r.get("is_vad_finished"):
            vad_finished = True
        if (r.get("extra") or {}).get("nonstream_result"):
            nonstream_result = True

    # 最终结果
    if nonstream_result or (not is_interim and vad_finished):
        return ASRResponse(
            type=ResponseType.FINAL_RESULT,
            text=text,
            is_final=True,
            vad_finished=vad_finished,
            raw_json=json_data,
            results=parsed_results,
            extra=parsed_extra,
        )

    # 中间结果
    return ASRResponse(
        type=ResponseType.INTERIM_RESULT,
        text=text,
        is_final=False,
        raw_json=json_data,
        results=parsed_results,
        extra=parsed_extra,
    )


# 网关在后端 RPC 阶段偶发返回的瞬时错误：同一段音频用新连接重试即可恢复。
_TRANSIENT_UPSTREAM_ERROR_HINTS = (
    "service discovery failure",
    "rpc error: code = 2",  # gRPC UNKNOWN：后端 RPC 阶段偶发失败
)
_TRANSIENT_UPSTREAM_STATUS_CODES = frozenset({50700000})

# 这些响应不代表已经产出识别文本，不阻断重试；VAD_START 只表示“检测到语音”，
# 重放音频时会再次触发，重复的 speech_started 对调用方无害。
_NON_SURFACED_RESPONSE_TYPES = frozenset({
    ResponseType.TASK_STARTED,
    ResponseType.SESSION_STARTED,
    ResponseType.HEARTBEAT,
    ResponseType.VAD_START,
    ResponseType.ERROR,
})


def _is_transient_error_message(message: Optional[str]) -> bool:
    lowered = (message or "").lower()
    return any(hint in lowered for hint in _TRANSIENT_UPSTREAM_ERROR_HINTS)


def is_transient_upstream_error(response: ASRResponse) -> bool:
    """Return True when an upstream ERROR response is a known transient failure."""
    if response.type != ResponseType.ERROR:
        return False
    if response.status_code in _TRANSIENT_UPSTREAM_STATUS_CODES:
        return True
    return _is_transient_error_message(response.error_msg)


def is_transient_asr_error(error: BaseException) -> bool:
    """Classify exceptions raised on the non-yielded (session init / transport) path."""
    if not isinstance(error, ASRError):
        return False
    response = error.response
    if response is not None and is_transient_upstream_error(response):
        return True
    return _is_transient_error_message(str(error))


# =============
# 便捷函数
# =============


async def transcribe(
    audio: str | Path | bytes,
    *,
    config: ASRConfig | None = None,
    on_interim: Callable[[str], None] | None = None,
    realtime: bool = False,
) -> str:
    """
    便捷函数：非流式语音识别

    Args:
        audio: 音频文件路径或 PCM 字节数据
        config: ASR 配置（可选）
        on_interim: 中间结果回调（可选）
        realtime: 是否模拟实时语音输入
            - True: 按音频实际时长发送，每帧间插入延迟，模拟实时的语音输入
            - False（默认）: 尽快发送所有帧，会更快拿到结果（不知道会不会被风控）

    Returns:
        最终识别文本
    """
    async with DoubaoASR(config) as asr:
        return await asr.transcribe(audio, on_interim=on_interim, realtime=realtime)


async def transcribe_stream(
    audio: str | Path | bytes,
    *,
    config: ASRConfig | None = None,
    realtime: bool = False,
) -> AsyncIterator[ASRResponse]:
    """
    便捷函数：流式语音识别（完整音频）

    Args:
        audio: 音频文件路径或 PCM 字节数据
        config: ASR 配置（可选）
        realtime: 是否模拟实时语音输入
            - True: 按音频实际时长发送，每帧间插入延迟，模拟实时的语音输入
            - False（默认）: 尽快发送所有帧，会更快拿到结果（不知道会不会被风控）

    Yields:
        ASRResponse 对象
    """
    async with DoubaoASR(config) as asr:
        async for resp in asr.transcribe_stream(audio, realtime=realtime):
            yield resp


async def transcribe_realtime(
    audio_source: AsyncIterator[AudioChunk],
    *,
    config: ASRConfig | None = None,
) -> AsyncIterator[ASRResponse]:
    """
    便捷函数：实时流式语音识别（支持麦克风等持续音频源）

    Args:
        audio_source: PCM 音频数据的异步迭代器
            - 每个 chunk 应为 16-bit PCM 数据
            - 采样率和声道数应与 config 中配置一致
        config: ASR 配置（可选）

    Yields:
        ASRResponse 对象
    """
    async with DoubaoASR(config) as asr:
        async for resp in asr.transcribe_realtime(audio_source):
            yield resp
