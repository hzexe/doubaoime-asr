import base64
from contextlib import contextmanager
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import tempfile
import time
from typing import Optional, Union

from pydantic import BaseModel


from .constants import (
    AID,
    ASR_CHANNELS,
    ASR_FRAME_DURATION_MS,
    ASR_SAMPLE_RATE,
    USER_AGENT,
    WEBSOCKET_URL,
)
from .device import DeviceCredentials, register_device, get_asr_token
from .sami import get_sami_token


@contextmanager
def _credential_file_lock(path: Path):
    """Serialize credential initialization across threads and processes."""
    lock_path = path.with_name(path.name + ".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+b") as lock_file:
        if lock_file.seek(0, os.SEEK_END) == 0:
            lock_file.write(b"\0")
            lock_file.flush()
        lock_file.seek(0)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(lock_file.fileno(), msvcrt.LK_LOCK, 1)
            try:
                yield
            finally:
                lock_file.seek(0)
                msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


def _jwt_is_expired(token: str, margin: int = 60) -> bool:
    """
    检查 JWT token 是否已过期（提前 margin 秒视为过期）
    """
    try:
        payload_b64 = token.split(".")[1]
        # JWT base64url 需要补齐 padding
        padding = 4 - len(payload_b64) % 4
        if padding != 4:
            payload_b64 += "=" * padding
        payload = json.loads(base64.urlsafe_b64decode(payload_b64))
        exp = payload.get("exp")
        if exp is None:
            return False
        return time.time() >= exp - margin
    except (IndexError, ValueError, json.JSONDecodeError):
        return False


class _AudioInfo(BaseModel):
    channel: int
    format: str
    sample_rate: int


class _SessionExtraConfig(BaseModel):
    app_name: str
    cell_compress_rate: int
    did: str
    enable_asr_threepass: bool
    enable_asr_twopass: bool
    input_mode: str


class SessionConfig(BaseModel):
    """
    ASR 任务开始前需要初始化 Session 的配置
    """
    audio_info: _AudioInfo
    enable_punctuation: bool
    enable_speech_rejection: bool
    extra: _SessionExtraConfig


@dataclass
class ASRConfig:
    """
    ASR 配置

    如果不提供 device_id 和 token，将自动注册设备并获取 token。

    示例:
        # 自动获取凭据（首次使用时会注册设备，不持久化）
        config = ASRConfig()

        # 使用已有凭据
        config = ASRConfig(device_id="1234567890123456", token="MyToken123")

        # 使用凭据文件（推荐，首次注册后自动缓存）
        config = ASRConfig(credential_path="~/.config/doubao-asr/credentials.json")

        # 凭据文件 + 覆盖部分参数
        config = ASRConfig(
            credential_path="~/.config/doubao-asr/credentials.json",
            token="NewToken",  # 覆盖文件中的 token
        )
    """
    url: str = WEBSOCKET_URL
    aid: str = AID
    user_agent: str = USER_AGENT

    device_id: Optional[str] = None # 空则自动获取
    token: Optional[str] = None     # 空则自动获取
    credential_path: Union[str, Path, None] = None
    """
    凭据文件路径
    """

    # 这些都是客户端给的默认值，挺通用的。其实我也没尝试过改了服务器会不会认
    # 音频配置
    sample_rate: int = ASR_SAMPLE_RATE
    channels: int = ASR_CHANNELS
    frame_duration_ms: int = ASR_FRAME_DURATION_MS
    # 会话配置
    enable_punctuation: bool = True
    enable_speech_rejection: bool = False
    enable_asr_twopass: bool = True
    enable_asr_threepass: bool = True
    # 这里是输入法当前作用在哪个应用上
    # 可能服务器会根据当前所使用的程序调整不同的语音识别策略？？
    # 这里用 Chrome 浏览器，算是比较通用的了吧？
    app_name: str = "com.android.chrome"

    # 连接配置
    connect_timeout: float = 10.0
    recv_timeout: float = 10.0

    # 上游偶发瞬时错误（例如网关返回 service discovery failure）的整段重试
    max_attempts: int = 3
    retry_backoff: float = 0.5
    # 实时路径重试前等待音频源结束（客户端 commit）的最长秒数；超时则放弃重试。
    # 需覆盖客户端说完一整句话所需时间：瞬时错误可能在音频流中途到达，此时
    # 必须继续读完整段音频才能重放。与 websocket_api.AUDIO_IDLE_TIMEOUT_SECONDS
    # 对齐为 30 秒；客户端 commit 时 drain 会立即结束，30 秒只是上限。
    retry_drain_timeout: float = 30.0

    # 内部状态
    _credentials: Optional[DeviceCredentials] = field(default=None, repr=None)
    _initialized: bool = field(default=False, repr=False)
    _wave_client: Optional[object] = field(default=None, repr=False)

    def _load_credentials_from_file(self) -> Optional[DeviceCredentials]:
        """Load credentials; never treat a corrupt existing file as a cache miss."""
        if self.credential_path is None:
            return None

        path = Path(self.credential_path).expanduser()
        if not path.exists():
            return None

        try:
            with path.open("r", encoding="utf-8") as file:
                data = json.load(file)
            credentials = DeviceCredentials.model_validate(data)
        except (json.JSONDecodeError, OSError, TypeError, ValueError) as exc:
            raise ValueError(
                f"Credentials file exists but cannot be read: {path}. "
                "Fix or move the file; it was not overwritten."
            ) from exc

        if not credentials.device_id:
            raise ValueError(
                f"Credentials file exists but has no device_id: {path}. "
                "It was not overwritten."
            )
        return credentials

    def _save_credentials_to_file(self, creds: DeviceCredentials):
        """Atomically persist credentials with owner-only permissions on POSIX."""
        if self.credential_path is None:
            return

        path = Path(self.credential_path).expanduser()
        path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=path.parent,
                prefix=f".{path.name}.", suffix=".tmp", delete=False,
            ) as file:
                temp_path = Path(file.name)
                json.dump(creds.model_dump(), file, indent=2, ensure_ascii=False)
                file.write("\n")
                file.flush()
                os.fsync(file.fileno())
            if os.name != "nt":
                os.chmod(temp_path, 0o600)
            os.replace(temp_path, path)
        finally:
            if temp_path is not None and temp_path.exists():
                temp_path.unlink()

    def ensure_credentials(self):
        """Load cached credentials or register once and persist the result.

        A present but invalid cache fails closed. A missing cache is initialized
        under a cross-process lock so concurrent workers do not register multiple
        devices or overwrite one another's credentials.
        """
        if self._initialized:
            return

        user_device_id = self.device_id
        user_token = self.token
        credential_path = (
            Path(self.credential_path).expanduser()
            if self.credential_path is not None else None
        )

        def initialize():
            file_creds = self._load_credentials_from_file()
            if file_creds is not None:
                self._credentials = file_creds
                if self.device_id is None:
                    self.device_id = file_creds.device_id
                if self.token is None and file_creds.token:
                    self.token = file_creds.token

            changed = False
            if self.device_id is None:
                self._credentials = register_device()
                if self._credentials is None or not self._credentials.device_id:
                    raise RuntimeError("Device registration did not return a valid device_id")
                self.device_id = self._credentials.device_id
                changed = True

            if self.token is None:
                cdid = self._credentials.cdid if self._credentials else None
                self.token = get_asr_token(self.device_id, cdid)
                if not self.token:
                    raise RuntimeError("ASR token endpoint returned an empty token")
                changed = True

            if credential_path is not None and (changed or file_creds is None):
                if self._credentials is None:
                    self._credentials = DeviceCredentials(device_id=self.device_id)
                self._credentials.device_id = self.device_id
                self._credentials.token = self.token
                self._save_credentials_to_file(self._credentials)

            self._initialized = True

        if credential_path is None:
            initialize()
        else:
            with _credential_file_lock(credential_path):
                initialize()

        # Explicit constructor values continue to override the cache for this instance.
        if user_device_id is not None:
            self.device_id = user_device_id
        if user_token is not None:
            self.token = user_token
    
    @property
    def ws_url(self) -> str:
        self.ensure_credentials()
        return f'{self.url}?aid={self.aid}&device_id={self.device_id}'
    
    @property
    def headers(self) -> dict[str, str]:
        return {
            "User-Agent": self.user_agent,
            "proto-version": "v2",
            "x-custom-keepalive": "true"
        }

    def session_config(self) -> SessionConfig:
        self.ensure_credentials()
        audio_info = _AudioInfo(
            channel=self.channels,
            format="speech_opus",
            sample_rate=self.sample_rate,
        )
        extra = _SessionExtraConfig(
            app_name=self.app_name,
            cell_compress_rate=8,
            did=self.device_id,
            enable_asr_threepass=self.enable_asr_threepass,
            enable_asr_twopass=self.enable_asr_twopass,
            input_mode="tool",
        )

        return SessionConfig(
            audio_info=audio_info,
            enable_punctuation=self.enable_punctuation,
            enable_speech_rejection=self.enable_speech_rejection,
            extra=extra,
        )
    
    def get_token(self) -> str:
        self.ensure_credentials()
        return self.token

    def _on_wave_session_update(self, session) -> None:
        """
        Wave 会话更新时的回调，将新会话同步到凭据缓存
        """
        if self._credentials:
            self._credentials.wave_session = session.to_dict()
            self._save_credentials_to_file(self._credentials)

    def get_wave_client(self):
        """
        获取 WaveClient 实例（懒加载，自动管理握手）

        会从凭据缓存中恢复未过期的会话，避免重复握手。
        会话刷新时自动同步回凭据文件。
        """
        from .wave_client import WaveClient, WaveSession

        self.ensure_credentials()
        if self._wave_client is None:
            # 尝试从缓存恢复会话
            cached_session = None
            if self._credentials and self._credentials.wave_session:
                try:
                    session = WaveSession.from_dict(self._credentials.wave_session)
                    if not session.is_expired():
                        cached_session = session
                except (KeyError, ValueError):
                    pass

            self._wave_client = WaveClient(
                self.device_id,
                self.aid,
                session=cached_session,
                on_session_update=self._on_wave_session_update,
            )
        return self._wave_client

    def get_sami_token(self) -> str:
        """
        获取 SAMI token（用于 NER 等服务）

        优先从缓存的凭据中获取未过期的 token，否则请求新的并缓存。
        """
        self.ensure_credentials()

        # 优先使用已缓存且未过期的 sami_token
        if (self._credentials
                and self._credentials.sami_token
                and not _jwt_is_expired(self._credentials.sami_token)):
            return self._credentials.sami_token

        # 请求新的 sami_token
        cdid = self._credentials.cdid if self._credentials else None
        sami_token = get_sami_token(cdid)

        # 缓存到凭据中
        if self._credentials:
            self._credentials.sami_token = sami_token
            self._save_credentials_to_file(self._credentials)

        return sami_token