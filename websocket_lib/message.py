import asyncio
from typing import AsyncGenerator

from websocket_lib.enums import DataFrameType
from websocket_lib.errors import ConnectionClosed


class Message:
    def __init__(self, frame_type: DataFrameType) -> None:
        self._frame_type: DataFrameType = frame_type
        # bounded queue (to provide backpressure) for message fragments as provided from the reader and intented
        # for the user for asynchronous iteration, each element consists of the fragment's data and whether it is the last fragment of this message
        self._fragments: asyncio.Queue[tuple[bytes, bool]] = asyncio.Queue(1)
        self._close_future: asyncio.Future[ConnectionClosed] = asyncio.get_event_loop().create_future()

    @property
    def frame_type(self) -> DataFrameType:
        return self._frame_type

    def signal_close(self, exc: ConnectionClosed):
        """Intented for the reader to signal unexpected closure of the connection"""
        if not self._close_future.done():
            self._close_future.set_result(exc)

    async def provide_fragment(self, d: bytes, final: bool):
        await self._fragments.put((d, final))

    async def fragments(self) -> AsyncGenerator[bytes]:
        """Asynchronously iterate over the fragments of a (logical) message as they are received. If the connection is closed, raises ConnectionClosed, or more
        specifically, ConnectionClosedOk if connection was closed noramlly and ConnectionClosedError for abnormal closures"""
        loop = asyncio.get_running_loop()
        while True:
            # create first task to get the next fragment
            get_task = loop.create_task(self._fragments.get())
            # race against a second task waiting for the signaling of completion of the connection closure
            # by completion of the future
            # (if queue is not empty, it should be always completed first)
            done, pending = await asyncio.wait([get_task, self._close_future], return_when=asyncio.FIRST_COMPLETED)  # wait for the first task of either to complete

            # cancel remaining task
            for p in pending:
                p.cancel()

            if self._close_future in done:
                raise self._close_future.result()  # reraise exception and exit

            frag: bytes
            finished: bool
            frag, finished = get_task.result()
            yield frag
            if finished:
                break