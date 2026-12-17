import asyncio

import pytest

import doubaoime_asr.asr as asr_module
from doubaoime_asr.asr import DoubaoASR, FrameState, _SessionState
from doubaoime_asr.config import ASRConfig
from doubaoime_asr.constants import ASR_CHANNELS, ASR_FRAME_DURATION_MS, ASR_SAMPLE_RATE
from doubaoime_asr.asr_pb2 import AsrRequest, AsrResponse


class FakeOpusEncoder:
    def __init__(self):
        self.frames = []

    def encode(self, pcm, samples_per_frame):
        self.frames.append((pcm, samples_per_frame))
        return b"opus" + len(self.frames).to_bytes(1, "big")


class FakeWebSocket:
    def __init__(self):
        self.messages = []

    async def send(self, payload):
        self.messages.append(payload)


async def collect_chunks(*chunks):
    for chunk in chunks:
        yield chunk


def decode_audio_requests(messages):
    requests = []
    for message in messages:
        request = AsrRequest()
        request.ParseFromString(message)
        if request.method_name == "TaskRequest":
            requests.append(request)
    return requests


def test_service_and_sdk_share_the_same_default_pcm_contract():
    config = ASRConfig(token="test-token", device_id="test-device")
    assert (config.sample_rate, config.channels, config.frame_duration_ms) == (
        ASR_SAMPLE_RATE, ASR_CHANNELS, ASR_FRAME_DURATION_MS
    )
    session = config.session_config()
    assert session.audio_info.sample_rate == ASR_SAMPLE_RATE
    assert session.audio_info.channel == ASR_CHANNELS


@pytest.mark.asyncio
async def test_realtime_sender_buffers_short_chunks_and_flushes_tail_as_last_frame():
    client = DoubaoASR(ASRConfig(token="test-token", device_id="test-device"))
    opus = FakeOpusEncoder()
    client._encoder._encoder = opus
    ws = FakeWebSocket()
    frame_bytes = ASR_SAMPLE_RATE * ASR_FRAME_DURATION_MS // 1000 * 2
    first = b"\x01\x00" * 200
    second = b"\x02\x00" * 150
    tail = b"\x03\x00" * 50

    await client._send_audio_realtime(
        ws, collect_chunks(first, second, tail), _SessionState()
    )

    requests = decode_audio_requests(ws.messages)
    assert len(requests) == 2
    assert requests[0].frame_state == FrameState.FRAME_STATE_FIRST
    assert requests[1].frame_state == FrameState.FRAME_STATE_LAST
    assert [samples for _, samples in opus.frames] == [frame_bytes // 2] * 2
    assert opus.frames[0][0] == first + second[: frame_bytes - len(first)]
    remaining = second[frame_bytes - len(first):] + tail
    assert opus.frames[1][0].startswith(remaining)
    assert len(opus.frames[1][0]) == frame_bytes
    assert any(
        AsrRequest.FromString(message).method_name == "FinishSession"
        for message in ws.messages
    )


@pytest.mark.asyncio
async def test_realtime_sender_marks_exact_frame_boundary_with_terminal_silence_frame():
    client = DoubaoASR(ASRConfig(token="test-token", device_id="test-device"))
    opus = FakeOpusEncoder()
    client._encoder._encoder = opus
    ws = FakeWebSocket()
    frame_bytes = ASR_SAMPLE_RATE * ASR_FRAME_DURATION_MS // 1000 * 2

    await client._send_audio_realtime(
        ws, collect_chunks(b"\x00\x00" * (frame_bytes // 2)), _SessionState()
    )

    requests = decode_audio_requests(ws.messages)
    assert [request.frame_state for request in requests] == [
        FrameState.FRAME_STATE_FIRST,
        FrameState.FRAME_STATE_LAST,
    ]
    assert opus.frames[1][0] == b"\x00" * frame_bytes


@pytest.mark.asyncio
async def test_realtime_sender_rejects_odd_pcm_bytes_instead_of_padding_invalid_samples():
    client = DoubaoASR(ASRConfig(token="test-token", device_id="test-device"))
    ws = FakeWebSocket()

    with pytest.raises(ValueError, match="even number of bytes"):
        await client._send_audio_realtime(ws, collect_chunks(b"\x01"), _SessionState())

    assert ws.messages == []


@pytest.mark.asyncio
async def test_realtime_sender_flushes_short_tail_and_finishes_session():
    client = DoubaoASR(ASRConfig(token="test-token", device_id="test-device"))
    opus = FakeOpusEncoder()
    client._encoder._encoder = opus
    ws = FakeWebSocket()
    short = b"\x7f\x00" * 80

    await client._send_audio_realtime(ws, collect_chunks(short), _SessionState())

    requests = decode_audio_requests(ws.messages)
    assert len(requests) == 1
    assert requests[0].frame_state == FrameState.FRAME_STATE_LAST
    assert opus.frames[0][0][: len(short)] == short
    assert opus.frames[0][0][len(short):] == b"\x00" * (640 - len(short))
    assert AsrRequest.FromString(ws.messages[-1]).method_name == "FinishSession"


@pytest.mark.asyncio
async def test_upstream_receiver_close_cancels_blocked_audio_producer(monkeypatch):
    started = asyncio.Event()
    closed = asyncio.Event()

    class FakeSocketContext:
        async def __aenter__(self):
            return object()

        async def __aexit__(self, exc_type, exc, tb):
            return False

    async def initialize(_ws, _state):
        if False:
            yield None

    async def receiver(_ws, _state, queue):
        await queue.put(None)

    async def audio_source():
        try:
            started.set()
            await asyncio.Event().wait()
            yield b"\x00\x00"
        finally:
            closed.set()

    client = DoubaoASR(ASRConfig(token="test-token", device_id="test-device"))
    monkeypatch.setattr(asr_module.websockets, "connect", lambda *args, **kwargs: FakeSocketContext())
    monkeypatch.setattr(client, "_initialize_session", initialize)
    monkeypatch.setattr(client, "_receive_responses", receiver)

    events = [event async for event in client.transcribe_realtime(audio_source())]

    assert events == []
    assert started.is_set()
    assert closed.is_set()


class FakeResponseWebSocket(FakeWebSocket):
    def __init__(self, *responses):
        super().__init__()
        self.responses = list(responses)

    async def recv(self):
        if not self.responses:
            raise AssertionError("unexpected receive after terminal response")
        return self.responses.pop(0)


def encode_response(message_type):
    response = AsrResponse()
    response.message_type = message_type
    return response.SerializeToString()


@pytest.mark.asyncio
async def test_session_finished_sends_finish_task_before_reporting_terminal_event():
    client = DoubaoASR(ASRConfig(token="test-token", device_id="test-device"))
    state = _SessionState(session_started=True)
    ws = FakeResponseWebSocket(
        encode_response("SessionFinished"), encode_response("TaskFinished")
    )
    queue = asyncio.Queue()

    await client._receive_responses(ws, state, queue)

    assert [AsrRequest.FromString(message).method_name for message in ws.messages] == [
        "FinishTask"
    ]
    finish_task = AsrRequest.FromString(ws.messages[0])
    assert finish_task.token == "test-token"
    assert finish_task.service_name == "ASR"
    assert finish_task.request_id == state.request_id
    terminal = await queue.get()
    assert terminal.type == asr_module.ResponseType.SESSION_FINISHED
    assert await queue.get() is None
    assert state.is_finished
    assert state.finish_task_sent


@pytest.mark.asyncio
async def test_finish_task_cleanup_is_idempotent():
    client = DoubaoASR(ASRConfig(token="test-token", device_id="test-device"))
    state = _SessionState(session_started=True)
    ws = FakeResponseWebSocket(encode_response("TaskFinished"))

    await client._finish_task_if_needed(ws, state)
    await client._finish_task_if_needed(ws, state)

    assert len(ws.messages) == 1
    assert AsrRequest.FromString(ws.messages[0]).method_name == "FinishTask"


def test_task_finished_is_accepted_as_a_terminal_acknowledgement():
    parsed = asr_module._parse_response(encode_response("TaskFinished"))
    assert parsed.type == asr_module.ResponseType.TASK_FINISHED


@pytest.mark.asyncio
async def test_cancelling_after_session_start_releases_upstream_task(monkeypatch):
    socket = FakeResponseWebSocket(encode_response("TaskFinished"))

    class FakeSocketContext:
        async def __aenter__(self):
            return socket

        async def __aexit__(self, exc_type, exc, tb):
            return False

    async def initialize(_ws, state):
        yield asr_module.ASRResponse(type=asr_module.ResponseType.TASK_STARTED)
        state.session_started = True
        yield asr_module.ASRResponse(type=asr_module.ResponseType.SESSION_STARTED)

    client = DoubaoASR(ASRConfig(token="test-token", device_id="test-device"))
    monkeypatch.setattr(
        asr_module.websockets, "connect", lambda *args, **kwargs: FakeSocketContext()
    )
    monkeypatch.setattr(client, "_initialize_session", initialize)
    stream = client.transcribe_realtime(collect_chunks(b"\x00\x00"))

    assert (await anext(stream)).type == asr_module.ResponseType.TASK_STARTED
    assert (await anext(stream)).type == asr_module.ResponseType.SESSION_STARTED
    await stream.aclose()

    assert [AsrRequest.FromString(message).method_name for message in socket.messages] == [
        "FinishTask"
    ]


@pytest.mark.asyncio
async def test_task_finished_ack_does_not_send_finish_task_again():
    client = DoubaoASR(ASRConfig(token="test-token", device_id="test-device"))
    state = _SessionState(session_started=True)
    ws = FakeResponseWebSocket(encode_response("TaskFinished"))
    queue = asyncio.Queue()

    await client._receive_responses(ws, state, queue)

    assert ws.messages == []
    assert (await queue.get()).type == asr_module.ResponseType.SESSION_FINISHED
    assert await queue.get() is None


class BlockingResponseWebSocket(FakeResponseWebSocket):
    async def recv(self):
        if self.responses:
            return self.responses.pop(0)
        await asyncio.Event().wait()


@pytest.mark.asyncio
async def test_missing_task_finished_ack_is_reported_as_error():
    client = DoubaoASR(
        ASRConfig(token="test-token", device_id="test-device", recv_timeout=0.01)
    )
    state = _SessionState(session_started=True)
    ws = BlockingResponseWebSocket(encode_response("SessionFinished"))
    queue = asyncio.Queue()

    await client._receive_responses(ws, state, queue)

    assert len(ws.messages) == 1
    assert AsrRequest.FromString(ws.messages[0]).method_name == "FinishTask"
    error = await queue.get()
    assert error.type == asr_module.ResponseType.ERROR
    assert "TaskFinished acknowledgement" in error.error_msg
    assert await queue.get() is None


@pytest.mark.asyncio
async def test_realtime_sender_paces_burst_pcm_to_audio_clock(monkeypatch):
    client = DoubaoASR(ASRConfig(token="test-token", device_id="test-device"))
    opus = FakeOpusEncoder()
    client._encoder._encoder = opus
    ws = FakeWebSocket()
    frame_bytes = ASR_SAMPLE_RATE * ASR_FRAME_DURATION_MS // 1000 * 2
    sleep_calls = []

    async def record_sleep(delay):
        sleep_calls.append(delay)

    monkeypatch.setattr(asr_module.asyncio, "sleep", record_sleep)
    await client._send_audio_realtime(
        ws, collect_chunks(b"\x00\x00" * (frame_bytes // 2)), _SessionState()
    )

    requests = decode_audio_requests(ws.messages)
    assert len(requests) == 2
    assert requests[-1].frame_state == FrameState.FRAME_STATE_LAST
    assert len(sleep_calls) >= 1
    assert all(delay > 0 for delay in sleep_calls)
