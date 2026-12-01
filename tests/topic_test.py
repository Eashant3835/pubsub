import asyncio
from broker.server import Broker
from broker.topic import TopicManager
from broker.log import load_indexes, POSITIONS_PATH
from broker.protocol import encode_message, read_length, read_message, PREFIX_SIZE
import os

async def ask(reader, writer, message):
    writer.write(encode_message(message))
    await writer.drain()
    return await read_message(reader, await read_length(reader))

async def main():
    broker = Broker(TopicManager())
    load_indexes("logs")
    server = await asyncio.start_server(broker.handle_client, '127.0.0.1', 0)
    port = server.sockets[0].getsockname()[1]
    async with server:
        reader, writer = await asyncio.open_connection('127.0.0.1', port)

        # each of these should come back as an Error:
        assert (await ask(reader, writer, {"topic": "errtest"}))["type"] == "Error"                    
        assert (await ask(reader, writer, {"type": "fetch"}))["type"] == "Error"                       
        assert (await ask(reader, writer, {"topic": "errtest", "type": "bogus"}))["type"] == "Error"   
        assert (await ask(reader, writer, {"topic": "bad topic!", "type": "fetch", "consumer_id": "x"}))["type"] == "Error"

        bad = b"not json"
        writer.write(len(bad).to_bytes(PREFIX_SIZE, "big") + bad)
        await writer.drain()
        length = await read_length(reader)
        reply = await read_message(reader, length)
        assert reply["type"] == "Error"

        list = []

        for frame in (list, "boo", 345, None):
            assert (await ask(reader, writer, frame))["type"] == "Error"
            
        assert (await ask(reader, writer, {"topic": list, "type": "fetch", "consumer_id": "x"}))["type"] == "Error"

        assert (await ask(reader, writer, {"type": "fetch", "topic": "errtest", "consumer_id": list}))["type"] == "Error"

        assert (await ask(reader, writer, {"type": "publish", "topic": "errtest", "payload": "peekaboo"}))["type"] == "Error"

        assert (await ask(reader, writer, {"type": "fetch", "topic": "errtest", "consumer_id": "x"}))["type"] == "NothingYet"

        reply = await ask(reader, writer, {"type": "fetch", "topic": "errtest", "consumer_id": "x"})
        assert reply["type"] == "NothingYet"

        path = POSITIONS_PATH
        size_before = os.path.getsize(path) if os.path.exists(POSITIONS_PATH) else 0
        assert (await ask(reader,writer, {"type": "commit", "topic": "errtest", "consumer_id": list, "offset": 0}))["type"] == "Error"
        size_after = os.path.getsize(path) if os.path.exists(POSITIONS_PATH) else 0
        assert size_after == size_before
        writer.close()

asyncio.run(main())