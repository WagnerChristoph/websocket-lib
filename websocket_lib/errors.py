import h11


class WebsocketError(Exception):
    ...

# used internally to signal that a connected peer initiated the closing sequence
class PeerCloseError(WebsocketError):
    ...

# used to signal to message consumers a connection closure
class ConnectionClosed(WebsocketError):
    ...

# used to signal to message consumers a normal connection closure
class ConnectionClosedOk(ConnectionClosed):
    ...

# used to signal to message consumers a abnormal connection closure
class ConnectionClosedError(ConnectionClosed):
    ...

class InvalidHTTPRequest(WebsocketError):
    def __init__(self, err: str | None = None, resp: h11.Response | None = None) -> None:
        super().__init__(err)
        self.resp: h11.Response | None = resp

class HTTPRequestError(WebsocketError):
    def __init__(self, resp: h11.Response) -> None:
        super().__init__()
        self.resp: h11.Response= resp