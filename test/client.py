# using the websockets library

"""Client using the asyncio API."""

import asyncio
from websockets.asyncio.client import connect
import logging

async def hello():
    async with connect("ws://localhost:8765/test") as websocket:
        await websocket.send("Hello world!")
        message = await websocket.recv()
        print(message)
        await asyncio.sleep(100)


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    asyncio.run(hello())