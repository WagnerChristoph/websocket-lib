import logging
import asyncio

from websocket_lib import ClientWSConn

# simple client

async def main():
    reader, writer = await asyncio.open_connection("127.0.0.1", 8765)
    async with ClientWSConn(reader, writer) as conn:
        await conn.send_data("hello, world!")
        async for msg in conn.recv():
            print("received: {}".format(msg))
        await asyncio.sleep(10)

    

if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    asyncio.run(main())