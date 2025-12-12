import logging
import asyncio

from websocket_lib import ServerWSConn

# simple echo server



# client handling coroutine
async def on_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    print("client connected")
    async with ServerWSConn(reader, writer) as conn:
        async for m in conn.recv():
            print("received new message [{}]: {}".format(len(m), m if isinstance(m, str) else m.hex()))
            await conn.send_data(m)



async def main():
    server = await asyncio.start_server(
            on_client, '127.0.0.1', 8765)
    print("started server")
    async with server:
        await server.serve_forever()
    

if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    asyncio.run(main())