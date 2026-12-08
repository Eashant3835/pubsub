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

topic = "dedupe_topic"
path = os.path.join("logs", topic + ".log")
publish = {"type": "publish", "topic": topic, "id": "test_id", "payload": "test"}

async def main():
    broker = Broker(TopicManager())
    load_indexes("logs")
    server = await asyncio.start_server(broker.handle_client, '127.0.0.1', 0)
    port = server.sockets[0].getsockname()[1]
    reader, writer = await asyncio.open_connection('127.0.0.1', port)
    try:
        assert (await ask(reader, writer, publish))["type"] == "PublishAck"
        assert (await ask(reader, writer, publish))["type"] == "PublishAck"
        reply = await ask(reader, writer, {"type": "fetch", "topic": topic, "consumer_id": "234"})
        assert reply["type"] == "FetchReply" and reply["offset"] == 0
        commit = {"type": "commit", "topic": topic, "consumer_id": "234", "offset": 0}
        writer.write(encode_message(commit))
        await writer.drain()
        await asyncio.sleep(0.5)
        assert (await ask(reader, writer, {"type": "fetch", "topic": topic, "consumer_id": "234"}))["type"] == "NothingYet"
        temp = []
        for bad_id in ("123", "hi hello this a veryyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy long string", 2, temp):
            assert(await ask(reader, writer, {**publish, "id": bad_id}))["type"] == "Error"
    finally:
        writer.close()
        server.close()
        await server.wait_closed()
        for p in (path, POSITIONS_PATH):
            if os.path.exists(p):
                os.remove(p)

asyncio.run(main())