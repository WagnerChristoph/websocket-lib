from dataclasses import dataclass

from websocket_lib.enums import FrameType


@dataclass
class WSConnectionRequestInfo:
    ws_key: str


@dataclass
class ReceivedFrame:
    fin: bool
    frame_type: FrameType
    payload: bytes