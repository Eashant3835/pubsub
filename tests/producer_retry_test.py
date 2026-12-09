import asyncio, os
import client.producer as producer_module
from client.producer import Producer
from broker.server import Broker
from broker.topic import TopicManager
from broker.log import load_indexes, indexes, POSITIONS_PATH

producer_module.ATTEMPT_TIME = 0.5
producer_module.BACKOFF = 0.5
producer_module.JITTER = 0.1

topic = "producer"
log_path = os.path.join("logs", topic + ".log")

async def main():
    broker = Broker(TopicManager())
    load_indexes("logs")
    state = {"dropped": False, "seen": False}
    writers = []
    class DropFirstAck:
        def __init__(self, real):
            self.real = real
            self.drop = not state["seen"]
            state["seen"] = True

        def write(self, data):
            if self.drop:
                state["dropped"] = True
                self.real.close()
            else:
                self.real.write(data)

        async def drain(self):
            if not self.drop:
                await self.real.drain()

        def close(self):
            self.real.close()
    async def tracking_handler(reader, writer):
        writers.append(writer)
        await broker.handle_client(reader, DropFirstAck(writer))
    server = await asyncio.start_server(tracking_handler, '127.0.0.1', 8888)
    producer = Producer()
    try:
        reply = await producer.publish(topic, "test")
        assert reply["type"] == "PublishAck"
        assert state["dropped"]                       
        assert len(indexes[topic]) == 1              
    finally:
        await producer.close()
        server.close()
        for w in writers:
            w.close()
        await server.wait_closed()
        for p in (log_path, POSITIONS_PATH):
            if os.path.exists(p):
                os.remove(p)

asyncio.run(main())