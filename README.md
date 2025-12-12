### Overview
A simple python asynchronous (using the asyncio library) implementation of the WebSocket protocol for educational purposes.  
All I/O and message handling is implemented fully asynchronously, with the connection classes (`ServerWSConn`/`ClientWSConn`) expected to be used as asynchronous context managers.  
The initial HTTP handshake is only implemented for HTTP/1.1 (with the HTTP protocol/message handling performed by [h11](https://h11.readthedocs.io/en/latest/)).  
Can be used as a server as well as a client endpoint, for examples see: [client](./example_client.py), [server](./example_server.py).  
No extensions/subprotocols are implemented.  
This implementation (esp. API design) is inspired by the [websockets](https://websockets.readthedocs.io/) library.