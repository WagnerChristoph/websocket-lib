import asyncio
import base64
import binascii
import itertools
import logging
import random
from abc import ABC, abstractmethod
from contextlib import asynccontextmanager
from hashlib import sha1
from typing import AsyncGenerator, Iterable, Iterator, Self

import h11

from websocket_lib.data import ReceivedFrame, WSConnectionRequestInfo
from websocket_lib.enums import FrameType
from websocket_lib.errors import (ConnectionClosedError, ConnectionClosedOk,
                                  HTTPRequestError, InvalidHTTPRequest,
                                  PeerCloseError, WebsocketError)
from websocket_lib.frames import (BinaryFrame, CloseFrame, ContinuationFrame,
                                  ControlFrame, Frame, PongFrame, TextFrame)
from websocket_lib.message import Message

logger = logging.getLogger(__name__)

# todo: compression extension: https://www.rfc-editor.org/rfc/rfc7692.html


class AsyncWSConn(ABC):
    """Implements the WebSocket protocol acting as connection which can be read from and written to. Expects a pair of asyncio (StreamReader, StreamWriter), belonging to a connected socket.
    Any concrete subclass must implement the HTTP handshake according to its role (client/server) in the `_do_handshake` method.
    Must be used as an asynchronous Contextmanager; performs the HTTP handshake on entering (`__aenter__()`) the context manager, after the successful completion of which the protocol is switched and the WebSocket connection is open.
    On any exit tries to properly clos the connection (closing handshake using mutual Close frames) before closing the underlying socket. Allows to send and receive text and binary frames as wells as fragmented messages."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:

        self._reader: asyncio.StreamReader = reader
        self._writer: asyncio.StreamWriter = writer

        # set upon reception of a Close frame from the peer, i.e. the initiation of the closing sequence
        self._received_closed: asyncio.Future[CloseFrame] = asyncio.get_running_loop().create_future()
        self._task_group: asyncio.TaskGroup = asyncio.TaskGroup()  # for managing background tasks, currently the reader task
        # a list of task handles for the task contained in the Taskgroup, as we don't have any means to terminate the Taskgroup,
        # we need a way of cancelling all contained tasks first, then wait for the Taskgroup to finish
        self._tasks: list[asyncio.Task] = []
        self._closed: bool = False  # whether this connection is closed, i.e. no more data frames must be sent, because we have sent a Close frame (initiated the connection closure)
        self._closed_lock: asyncio.Lock = asyncio.Lock()  # to guard/synchronize access to the _closed attribute
        self._send_lock: asyncio.Lock = asyncio.Lock()  # used for serialization of message to send, to avoid interleaving of messages' fragments
        self._reader_task: asyncio.Task
        
        # queue to allow the consumer (=user) to subscribe for newly received messages (to enable an asynchronous generator)
        self._msg_queue: asyncio.Queue[Message] = asyncio.Queue(1)  # bounded queue to provide backpressure (only read the next message upon consumption by the user)

        # if set, the logical message (may consist of multiple fragments), that is currently being received,
        # to which potential continuation frames will be associated to
        self._cur_msg: Message | None = None

    @abstractmethod
    async def _do_handshake(self) -> bool:
        """Perform initial HTTP handshake"""

    async def __aenter__(self) -> Self:
        self._task_group = await self._task_group.__aenter__()  # needed to be able to handle exceptions from reader task in __aexit__
        logger.debug("initiating connection")

        if not await self._do_handshake():
            logger.error("opening handshake failed")
            raise WebsocketError("handshake failed")
        logger.debug("handshake successful, switching to WebSocket")
        logger.info("connection is open")
        self._reader_task = self._task_group.create_task(self.reader_task())
        self._tasks.append(self._reader_task)

        return self

    async def __aexit__(self, exc_type, exc, tb):
        # notes:
        # - ctrl-c results in receiving CancelledError followed by KeyboardInterrupt
        # - if __aexit__ is called due to a exception occurring in any (background) task,
        # the CancelledError with which the task was cancelled is supplied as the argument,
        # and the causing exception can be retrieved from the TaskGroup
        logger.info("closing connection")
        causing_exc: Exception | None = None
        try:
            if self._received_closed.done():
                # peer-initiated closing sequence:
                # reader task has exited (and is not needed anymore anyway)

                # send Close frame as response
                async with self._closed_lock:
                    close_frame: CloseFrame = self._received_closed.result()  # the received Close frame


                    # todo: log frame, check error condition

                    await self._send_now(CloseFrame(close_frame.status_code, close_frame.reason))  # mirror Close frame
                    self._closed = True



            else:
                # we initiate the closing sequence,
                # either because of a regular context manager exit (no exception provided to __aenter__),
                # a KeyboardInterrupt causing a CancelledError to be provided to __aenter__,
                # or some other (user) exception, or error condition (e.g. in the reader task)
                logger.debug("initiating connection closure")

                # if reading task has exited, retrieve possible causing exception
                # from TaskGroup (may happen if the shutdown cause is e.g. some protocol error)
                if self._reader_task.done():
                    try:
                        await self._task_group.__aexit__(exc_type, exc, tb)
                    except Exception as e:
                        # todo: possible re-raise or just log
                        causing_exc = e

                # default case or no exception
                cf: CloseFrame = CloseFrame(1000)  # regular exit
                if isinstance(exc, asyncio.CancelledError):
                    # premature user exit or exception in reading task
                    if causing_exc:  # may be e.g. a IncompleteReadError, if TCP connection was closed (although handling of that is not implemented)
                        cf = CloseFrame(1003)  # protocol error
                        # (could send other status codes with more granular with exception types)
                    else:
                        cf = CloseFrame(1001)   # going away (user cancelled)
                await self._close_conn(cf)  # close down connection

            # make sure all tasks are cancelled and exit the TaskGroup if not already happended
            for t in self._tasks:
                t.cancel()
            try:
                await self._task_group.__aexit__(exc_type, exc, tb)
            except * PeerCloseError:
                logger.info("peer closed connection")
            # usually, no occurrence of a different exception expected at this point

        finally:
            # close any potential message (subscriber)
            if self._cur_msg:
                self._cur_msg.signal_close(ConnectionClosedError() if causing_exc else ConnectionClosedOk())
            logger.debug("closing TCP connection")
            self._writer.close()
            await self._writer.wait_closed()

        # if a exception other than PeerCloseError (which only signals the closure initiation by the peer),
        # re-raise the exception
        if causing_exc:
            raise causing_exc

        return True  # signal that the __aexit__ causing exception (in most times CancelledError) has been handled

    @asynccontextmanager
    async def _flush_output(self):
        try:
            yield
        finally:
            await self._writer.drain()

    async def _close_conn(self, cf: CloseFrame):

        # check if connection is already closed
        logger.debug("closing connection")
        async with self._closed_lock:
            if self._closed:
                raise ValueError("cannot close already closed connection")
            
            # continue holding lock to ensure that any Close frame sent by the peer and received in between
            # (after calling this method and before setting the _closed attribute) is associated (as response) with our
            # initiated closing sequence (by blocking the receiver task to check said _closed attribute), instead of
            # a peer-initiated close (where we would respond with another Close frame)
            await self._send_now(cf)  # make sure Close frame is sent before connection is closed
            self._closed = True  # mark connection as closed, prevent further sending of frames

        # best effort:
        # wait for the peer's response, but only if our reading task has not yet exited (e.g. caused by some
        # protocol error)
        if not self._reader_task.done():
            await self._received_closed

    def _send_frame_raw(self, frame: Frame):
        logger.debug("sending frame: {}".format(frame))
        d: bytes = self._serialize_frame(frame)
        logger.debug("> {}".format(d[:30].hex(" ")) + ("..." if len(d) > 30 else ""))
        # send frame
        self._writer.write(d)


    async def _send_now(self, frame: ControlFrame):
        # allows for immediate sending of control frames, disregarding waiting for any potential ongoing
        # message sending transaction (consisting of multiple fragments) to conclude, by injecting the frame
        # (possible interleaved into fragment frames) at once into the stream of sent frames (which is
        # only allowed for control frames).
        # Also omits the check for the connection's openness, i.e. allows sending control frames even on
        # a closed connection 
        async with self._flush_output():
            self._send_frame_raw(frame)

    async def send_data(self, data: str | bytes | Iterable[str] | Iterable[bytes]):
        """Send a single message with a payload consisting of either a string or bytes object, if the provided data object
        is either a single string or bytes,
        or a fragmented messages with the fragments' payloads consisting of the elements of the provided iterable"""
        await self.send_frames_async(self._build_fragments(data))

    async def _build_fragments(self, data: str | bytes | Iterable[str] | Iterable[bytes]) -> AsyncGenerator[TextFrame | BinaryFrame | ContinuationFrame]:
        # single frames
        if isinstance(data, str):
            yield TextFrame(True, data.encode("utf-8"))
        elif isinstance(data, bytes):
            yield BinaryFrame(True, data)
        else:
            # message consisting of multiple fragments
            try:
                # check if iterable
                it: Iterator[bytes | int | str] = iter(data)
            except TypeError:
                raise ValueError("invalid data type, must be either str or bytes or Iterable thereof")

            data_type: type[str] | type[int] | type[bytes]  # the determined type

            # initial frame
            init_data: int | str | bytes = next(it)
            if not init_data:
                return
            data_type = type(init_data)
            if isinstance(init_data, str):
                yield TextFrame(False, init_data.encode("utf-8"))
            elif isinstance(init_data, bytes):
                yield BinaryFrame(False, init_data)
            else:
                raise ValueError("unsupported data: '{}'".format(init_data.__class__.__name__))
            
            # send continuation frames as needed for further fragments
            for chunk in it:
                # type must not change
                if type(chunk) is not data_type:
                    raise ValueError("heterogenous iterable not supported")
                payload: bytes
                if isinstance(chunk, str):
                    payload = chunk.encode("utf-8")
                elif isinstance(chunk, bytes):
                    payload = chunk
                else:
                    raise ValueError("unsupported data: '{}'".format(chunk.__class__.__name__))
                yield ContinuationFrame(False, payload)

            # final, empty completing fragment
            yield ContinuationFrame(fin=True, payload=bytes())


    async def send_single_frame(self, frame: Frame):
        async with self._send_lock:
            # check openness
            async with self._closed_lock:
                if self._closed:
                    raise ValueError("connection closed")
            async with self._flush_output():
                self._send_frame_raw(frame)

    async def send_frames_async(self, gen: AsyncGenerator[Frame]):
        # write all frames from the async generator atomically, i.e. as a fixed/uninterruptible sequence of frames (think of a transaction),
        # e.g. a train of message fragments consituting a single message

        # acquire sendlock to prevent interleaving of messages
        async with self._send_lock:
            async with self._flush_output():  # only flush output after all frames sent
                async for f in gen:
                    # check connection openness before each frame
                    async with self._closed_lock:
                        if self._closed:
                            raise ValueError("connection closed")
                    self._send_frame_raw(f)

    async def reader_task(self):
        # note: does not track the peer's state (so e.g. for disregarding any data sent after having received a Close frame)
        logger.debug("starting reader task")
        try:
            d: bytes
            while True:
                # read + parse next frame
                d = await self._reader.readexactly(2)
                fin: bool = bool(d[0] & 0x80)
                frame_type: FrameType = FrameType(d[0] & 0x0F)
                mask: bool = bool(d[1] & 0x80)
                masking_key: bytes = bytes()
                payload_len: int = int(d[1] & 0x7F)
                if payload_len == 126:
                    payload_len = int.from_bytes(await self._reader.readexactly(2), "big", signed=False)
                elif payload_len == 127:
                    payload_len = int.from_bytes(await self._reader.readexactly(8), "big", signed=False)
                
                if mask:
                    masking_key = await self._reader.readexactly(4)
                logger.debug("received new {}: fin: {}, mask: {}{}, payload len: {}".format(frame_type.name, fin, mask, ", masking key: {}".format(masking_key.hex()) if mask else "", payload_len))
                payload: bytes = await self._reader.readexactly(payload_len)
                logger.debug("read {} bytes of payload".format(payload_len))
                if mask:
                    if not masking_key:
                        raise ValueError("missing masking key")
                    payload = bytes(a^b for a, b in zip(itertools.cycle(masking_key), payload))  # unmask
                await self._handle_frame(ReceivedFrame(fin, frame_type, payload))
        except asyncio.CancelledError:
            logger.debug("reader task cancelled")
            raise
    

    async def _handle_frame(self, frame: ReceivedFrame):
        match frame.frame_type:
            case FrameType.CLOSE_FRAME:
                if self._received_closed.done():
                    logger.warning("received unexpected second close frame")
                else:
                    cf: CloseFrame = CloseFrame.parse(frame.payload)
                    self._received_closed.set_result(cf)
                    async with self._closed_lock:
                        if not self._closed:
                            logger.debug("peer initiated closing sequence: {}".format(cf))
                            # peer initiated closing sequence, alert and exit
                            # note: forcing the async context manager to exit is only (?) possible through raising an exception,
                            # ideally, one could raise the exception not on this (reading) task, but on the main/context manager task
                            # (signal the error condition directly), so that the reading task can stay alive for reading possible still following data
                            raise PeerCloseError()
                        else:
                            # connection already closed (=closing initiated by us, received close frame is response),
                            logger.debug("peer acknowledged connection closure: {}".format(cf))
                            # nothing else to be done

            case FrameType.TEXT_FRAME | FrameType.BINARY_FRAME:
                if self._cur_msg:
                    raise ValueError("data frame consitutes interleaved message")
                logger.debug("creating new message")
                m: Message = Message(frame.frame_type)
                self._cur_msg = m
                await self._msg_queue.put(m)
                await m.provide_fragment(frame.payload, final=frame.fin)
                if frame.fin:
                    logger.debug("current message is finished")
                    self._cur_msg = None
                raise ValueError("Test exception")
            case FrameType.CONTINUATION_FRAME:
                if not self._cur_msg:
                    raise ValueError("continuation frame without prior data frame")
                logger.debug("continuing current message")
                await self._cur_msg.provide_fragment(frame.payload, final=frame.fin)
                if frame.fin:
                    logger.debug("current message is finished")
                    self._cur_msg = None
            case FrameType.PONG_FRAME:
                # ignored
                ...
            case FrameType.PING_FRAME:
                logger.debug("responding with PONG")
                # send PONG frame with separate task
                asyncio.create_task(self.send_single_frame(PongFrame(frame.payload)))



    async def recv(self) -> AsyncGenerator[bytes | str]:
        """Receive messages. Returns an async generator over all received messages,
        every message's fragments will be buffered and concatenated and the resulting message
        will be returned as a whole. If the received messages is a text frame, automatically decodes the payload
        and returns the text. Only 1 consumer allowed at a time."""
        while True:
            # await new message from queue
            msg: Message = await self._msg_queue.get()
            payload: bytearray = bytearray()
            # await and concat all fragments
            async for c in msg.fragments():
                payload.extend(c)
            if msg.frame_type is FrameType.TEXT_FRAME:
                yield payload.decode("utf-8")
            else:
                yield bytes(payload)

    async def recv_streaming(self) ->AsyncGenerator[bytes]:
        """Receive the next message's frames asynchronously;
        returns an async generator over the next message frames' payloads"""
        msg: Message = await self._msg_queue.get()
        async for c in msg.fragments():
            yield c

    # helper
    def _encode_payload_len(self, l: int) -> bytes:
        if l <= 125:
            return bytes([l])
        elif l <= 65_535:
            return bytes([126]) + l.to_bytes(2, "big", signed=False)
        else:
            # assume < 2^63
            return bytes([127]) + l.to_bytes(8, "big", signed=False)


    @abstractmethod
    def shall_mask(self) -> bool:
        """Whether outgoing data shall be masked"""

    def _serialize_frame(self, f: Frame) -> bytes:
        b: bytearray = bytearray([(int(f.fin) << 7 | (f.opcode & 0x0F))])
        payload: bytearray = bytearray(f.get_payload())
        payload_len: bytearray = bytearray(self._encode_payload_len(len(payload)))
        mask: bool = self.shall_mask()
        payload_len[0] |= int(mask) << 7
        b.extend(payload_len)
        if mask:
            masking_key: bytes = random.randbytes(4)
            b.extend(masking_key)
            payload = bytearray(a^b for a, b in zip(itertools.cycle(masking_key), payload))  # mask payload
        b.extend(payload)

        return bytes(b)

# uses the h11 (Connection) as HTTP utility/implementation
class H11WSConn(AsyncWSConn):
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, h11_role) -> None:
        super().__init__(reader, writer)
        self._http_conn: h11.Connection = h11.Connection(our_role=h11_role)

        # todo: handle self._http_conn.trailing_data after protocol switch
        # (not absolutely needed if server does not immediately start sending WS data)

    async def _get_next_http_event(self) -> h11.Event | h11.NEED_DATA | h11.PAUSED:
        # read data from Streamreader until next event can be parsed
        while True:
            event = self._http_conn.next_event()
            if event is h11.NEED_DATA:
                r = await self._reader.read(2048)
                self._http_conn.receive_data(r)  # read some more data
                continue
            return event  # type: ignore

    async def _send_http_message(self, r: h11.Response | h11.InformationalResponse | h11.Request, eom: bool = True):
        # log message
        if isinstance(r, h11.Request):
            logger.debug(f"> {r.method.decode()} {r.target.decode()} HTTP/{r.http_version.decode()}")
        else:
            logger.debug(f"> HTTP/{r.http_version.decode()} {r.status_code} {r.reason.decode()}")
        for k, v in r.headers:
            logger.debug(f"> {k.decode()}: {v.decode()}")
        b: bytes = self._http_conn.send(r)
        if eom:  # also send end-of-message
            b += self._http_conn.send(h11.EndOfMessage())
        self._writer.write(b)
        await self._writer.drain()


# A WebSocket connection implementing the client role
class ClientWSConn(H11WSConn):

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        super().__init__(reader, writer, h11.CLIENT)
        self._http_conn: h11.Connection = h11.Connection(our_role=h11.CLIENT)


    async def _do_handshake(self) -> bool:
        ws_upgrade_key: bytes = random.randbytes(16)
        logger.debug("sending request")
        await self._send_http_message(h11.Request(method="GET", target="/", headers=[("Host", "myexample.org"), ("Upgrade", "websocket"),
                                                                                             ("Connection", "Upgrade"), ("Sec-WebSocket-Key", base64.b64encode(ws_upgrade_key).decode("ascii")),
                                                                                             ("Sec-WebSocket-Version", "13")]), eom=True)
        logger.debug("awaiting response")
        try:
            event = await self._get_next_http_event()
        except h11.ProtocolError as exc:
            logger.debug("error in HTTP protocol: {}".format(exc))
            return False
        # check response 
        # headers are ignored
        if not isinstance(event, h11.InformationalResponse):
            logger.debug("server rejected opening handshake: {}".format(event))
            return False
        # log response
        logger.debug(f"< HTTP/{event.http_version.decode()} {event.status_code} {event.reason.decode()}")
        for k, v in event.headers:
            logger.debug(f"< {k.decode()}: {v.decode()}")

        if event.status_code != 101:
            logger.debug("unexpected response status code: '{}'".format(event.status_code))
            return False
        if self._http_conn.our_state is not h11.SWITCHED_PROTOCOL or self._http_conn.their_state is not h11.SWITCHED_PROTOCOL:
            logger.debug("unexpected states: {}".format(self._http_conn.states))
            return False
        logger.debug("server accepted protocol switch")
        return True

    def shall_mask(self) -> bool:
        return True

# A WebSocket connection implementing the server role
class ServerWSConn(H11WSConn):

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        super().__init__(reader, writer, h11.SERVER)

    def shall_mask(self) -> bool:
        return False
    
    def _parse_headers(self, req: h11.Request) -> dict[str, str]:
        # lazy, simplified header parsing:
        # for multiple occurring headers, take only first value
        # don't join split headers (form a single value from multiple header lines with same key)

        # header keys all lowercase
        r: dict[str, str] = {}
        for k, v in req.headers:
            k_s: str = k.decode().lower()
            v_s: str = v.decode()
            if k_s not in r:
                r[k_s] = v_s
        return r
    
    def parse_request(self, r: h11.Request) -> WSConnectionRequestInfo:
        """parse and check if provided request is acceptable as handshake (opening) request"""
        if r.method != b"GET":
            raise InvalidHTTPRequest("Invalid method '{}'".format(r.method.decode()), h11.Response(status_code=405, headers=[("Allow", "GET"), ("Connection", "close")]))
        # ignoring request uri/resource name (accept all)
        # check headers
        headers: dict[str, str] = self._parse_headers(r)
        # don't check host header

        # note: the 'Connection' header is only valid for the immediate next recipient (hop-by-hop (and is removed by the next hop)),
        # and declares other headers to be only valid on a hop-by-hop basis as well (in our case the 'Upgrade' header ()), which
        # should therefore be removed by any intermediaries (https://httpwg.org/specs/rfc9110.html#field.connection)
        if headers.get("upgrade") != "websocket":
            raise InvalidHTTPRequest("missing or invalid 'Upgrade' header", h11.Response(status_code=426, headers=[("Connection", "Upgrade"), ("Upgrade", "websocket")]))
        if headers.get("connection") != "Upgrade":
            raise InvalidHTTPRequest("missing or invalid 'Connection' header", h11.Response(status_code=400, headers=[("Connection", "close")]))
        if "sec-websocket-key" not in headers:
            raise InvalidHTTPRequest("missing 'Sec-WebSocket-Key' header", h11.Response(status_code=400, headers=[("Connection", "close")]))
        ws_key: str = headers["sec-websocket-key"]
        try:
            if len(base64.b64decode(ws_key)) != 16:
                raise InvalidHTTPRequest("invalid 'Sec-WebSocket-Key' header", h11.Response(status_code=400, headers=[("Connection", "close")]))
        except binascii.Error as exc:
            raise InvalidHTTPRequest("invalid 'Sec-WebSocket-Key' header", h11.Response(status_code=400, headers=[("Connection", "close")])) from exc
        if "sec-websocket-version" not in headers:
            raise InvalidHTTPRequest("missing 'Sec-WebSocket-Version' header", h11.Response(status_code=400, headers=[("Connection", "close")]))
        if int(headers["sec-websocket-version"]) != 13:
            raise InvalidHTTPRequest("invalid 'Sec-WebSocket-Version' header", h11.Response(status_code=400, headers=[("Connection", "close")]))
        # ignore websocket protocols/extensions
        return WSConnectionRequestInfo(ws_key)


   
    def _handle_req(self, req: h11.Request) -> h11.InformationalResponse | h11.Response:
        """Handle the provided handshake request by parsing it and returning an appropriate response or raising
        a HTTPRequestError with an appropriate error response if an error occurred"""
        try:
            ws_info: WSConnectionRequestInfo = self.parse_request(req)
            # calculate the accept value
            ws_accept: str = base64.b64encode(sha1((ws_info.ws_key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode("ascii")).digest()).decode("ascii")
            return h11.InformationalResponse(status_code=101, headers=[("Upgrade", "websocket"), ("Connection", "Upgrade"),
                                                        ("Sec-WebSocket-Accept", ws_accept)])
        except InvalidHTTPRequest as exc:
            r = exc.resp if exc.resp else h11.Response(status_code=400, headers=[])
            logger.debug("invalid connection request: {}".format(exc), exc_info=exc)
            raise HTTPRequestError(r) from exc
        except Exception as exc:
            r = h11.Response(status_code=500, headers=[])
            logger.debug("internal error during handling of connection request: {}".format(exc), exc_info=exc)
            raise HTTPRequestError(r) from exc
    
    async def _do_handshake(self) -> bool:
        """Performs the initial handshake by reading and parsing the initial HTTP client request and sending
        a appropriate response. If the request was accepted and the handshake successful, return true, false else"""
        success: bool = False
        r: h11.Response | h11.InformationalResponse 

        logger.debug("initiating handshake, reading client's request")
        try:
            event = await self._get_next_http_event()  # get request
            event2 = await self._get_next_http_event()  # read end-of-message (for correct state tracking)
        except h11.ProtocolError as exc:
            logger.debug("error in HTTP protocol: {}".format(exc))
            return False

        if not isinstance(event, h11.Request):
            raise ValueError("expected handshake HTTP request")
        if not isinstance(event2, h11.EndOfMessage):
            logger.debug("expected no body in request")
            r = h11.Response(status_code=400, headers=[("Connection", "close")])
        else:
            # log request
            logger.debug(f"< {event.method.decode()} {event.target.decode()} HTTP/{event.http_version.decode()}")
            for k, v in event.headers:
                logger.debug(f"< {k.decode()}: {v.decode()}")
            try:
                r = self._handle_req(event)
                logger.debug("connection handshake request accepted")
                success = True
            except HTTPRequestError as exc:
                logger.info("connection rejected ({} {})".format(exc.resp.status_code, exc.resp.reason))
                r = exc.resp
        logger.debug("sending response")
        await self._send_http_message(r, eom=not success)

        # check resulting states
        if success and (self._http_conn.our_state is not h11.SWITCHED_PROTOCOL or self._http_conn.their_state is not h11.SWITCHED_PROTOCOL):
            logger.info("unexpected states: {}".format(self._http_conn.states))
            return False
        
        logger.info("http states: {}".format(self._http_conn.states))
        return success
