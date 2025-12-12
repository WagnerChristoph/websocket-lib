# using the websockets library

"""Echo server using the asyncio API."""

import asyncio
from websockets.asyncio.server import serve
import logging


async def echo(websocket):
    async for message in websocket:
        await websocket.send(message)


async def main():
    async with serve(echo, "localhost", 8765) as server:
        await server.serve_forever()


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    asyncio.run(main())