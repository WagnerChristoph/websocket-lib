from abc import ABC, abstractmethod
import logging
from typing import Self

from websocket_lib.enums import FrameType, StatusCode

logger = logging.getLogger(__name__)


class Frame(ABC):
    def __init__(self, fin: bool, opcode: FrameType) -> None:
        super().__init__()
        self._fin: bool = fin
        self._opcode: FrameType = opcode
    
    @property
    def fin(self) -> bool:
        return self._fin
    
    @property
    def opcode(self) -> FrameType:
        return self._opcode
    
    @abstractmethod
    def get_payload(self) -> bytes:
        ...
    
# frames with unstructured (or already serialized) payload
class PayloadFrame(Frame):
    def __init__(self, fin: bool, opcode: FrameType, payload: bytes, *args, **kwargs) -> None:
        super().__init__(fin, opcode, *args, **kwargs)
        self._payload: bytes = payload
    
    def get_payload(self) -> bytes:
        return self._payload

class ControlFrame(Frame):
    def __init__(self, opcode: FrameType, *args, **kwargs) -> None:
        super().__init__(True, opcode, *args, **kwargs)

class PingFrame(ControlFrame, PayloadFrame):
    def __init__(self, payload: bytes) -> None:
        super().__init__(FrameType.PING_FRAME, payload=payload)

    def __str__(self) -> str:
        return "PING (fin: {}) [{}]: {}".format(self.fin, len(self._payload), self._payload.hex())

class PongFrame(ControlFrame, PayloadFrame):
    def __init__(self, payload: bytes) -> None:
        super().__init__(FrameType.PONG_FRAME, payload=payload)

    def __str__(self) -> str:
        return "PONG (fin: {}) [{}]: {}".format(self.fin, len(self._payload), self._payload.hex())

class CloseFrame(ControlFrame):
    def __init__(self, status_code: int | None = None, reason: str |  None = None) -> None:
        if status_code is None and reason is not None:
            raise ValueError("reason not allowed without status code")
        super().__init__(FrameType.CLOSE_FRAME)
        self.status_code: int | None = status_code
        self.reason: str | None = reason

    def __str__(self) -> str:
        return "CLOSE (fin: {}){}{}".format(self.fin, " {}".format(self.status_code) if self.status_code is not None else "",
                                            " {}".format(self.reason) if self.reason is not None else "")

    def get_payload(self) -> bytes:
        b: bytearray = bytearray()
        if self.status_code:
            b.extend(self.status_code.to_bytes(2, "big", signed=False))
            if self.reason is not None:
                b.extend(self.reason.encode("utf-8"))
        return bytes(b)
    
    @classmethod
    def parse(cls, payload: bytes) -> Self:
        status_code: int | None = None
        reason: str | None = None
        if len(payload) >= 2:
            status_code = int.from_bytes(payload[:2], "big", signed=False)
            try:
                status_code = StatusCode(status_code)
            except ValueError:
                ...
            if len(payload) > 2:
                reason = payload[2:].decode("utf-8")
        return cls(status_code, reason)


# textframe contains binary payload (encoded text), as it could contain
# only a fragment of a larger text and may be split between a utf-8 character sequence
class TextFrame(PayloadFrame):
    def __init__(self, fin: bool, payload: bytes) -> None:
        super().__init__(fin, FrameType.TEXT_FRAME, payload)

    def __str__(self) -> str:
        return "TEXT (fin: {}) [{}]: {}".format(self.fin, len(self._payload), repr(self._payload))

class BinaryFrame(PayloadFrame):
    def __init__(self, fin: bool, payload: bytes) -> None:
        super().__init__(fin, FrameType.BINARY_FRAME, payload)

    def __str__(self) -> str:
        return "BINARY (fin: {}) [{}]".format(self.fin, len(self._payload))

class ContinuationFrame(PayloadFrame):
    def __init__(self, fin: bool, payload: bytes) -> None:
        super().__init__(fin, FrameType.CONTINUATION_FRAME, payload)

    def __str__(self) -> str:
        return "CONTINUATION (fin: {}) [{}]".format(self.fin, len(self._payload))