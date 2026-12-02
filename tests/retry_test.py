import asyncio, os
from broker.server import Broker
from broker.topic import TopicManager
from client.producer import Producer
from client.consumer import Consumer, FailedFetch
import client.consumer as consumer_module
from broker.log import POSITIONS_PATH

consumer_module.BACKOFF = 0.1
consumer_module.JITTER = 0.11
writers = []
topic = "retrytest"
path = os.path.join("logs", topic + ".log")


async def main():
    consumer = Consumer()
    producer = Producer()
    manager = TopicManager()
    broker = Broker(manager)
    async def tracking_handler(reader, writer):
        writers.append(writer)
        await broker.handle_client(reader, writer)
    server = await asyncio.start_server(tracking_handler, '127.0.0.1', 8888)
    try:
        await producer.connect()
        await producer.publish(topic, "HI")
        await producer.publish(topic, "BYE")
        await producer.publish(topic, "GREETINGS")
        producer.writer.close()
        print("producer closed")
        server.close()
        await server.wait_closed()
        print("server closed")
        try:
            await consumer.fetch(topic, "2345")
        except FailedFetch:
            pass
        else:
            raise AssertionError("Fail")
        finally:
            assert consumer.writer is None

        server = await asyncio.start_server(tracking_handler, '127.0.0.1', 8888)
        await consumer.connect()
        reply = await consumer.fetch(topic, "2345")
        await consumer.commit(topic, "2345", reply["offset"])
        await asyncio.sleep(0.5)
        assert reply["offset"] == 0 and reply["payload"] == "HI"
        server.close()
        for w in writers:
            w.close()
        await server.wait_closed()
        task = asyncio.create_task(consumer.fetch(topic, "2345"))
        await asyncio.sleep(0.5)
        server = await asyncio.start_server(tracking_handler, '127.0.0.1', 8888)
        reply2 = await task
        assert reply2["offset"] == 1 and reply2["payload"] == "BYE"

        reply3 = await consumer.fetch(topic, "2345")
        server.close()
        for w in writers:
            w.close()
        await server.wait_closed()
        writers.clear()
        task = asyncio.create_task(consumer.commit(topic, "2345", reply3["offset"]))
        await asyncio.sleep(0.5)
        server = await asyncio.start_server(tracking_handler, '127.0.0.1', 8888)
        await task
        await asyncio.sleep(0.5)
        reply4 = await consumer.fetch(topic, "2345")
        assert reply4["offset"] == 1
    finally:
        await consumer.close()
        server.close()
        for w in writers:
            w.close()
        await server.wait_closed()
        for p in (path, POSITIONS_PATH):
            if os.path.exists(p):
                os.remove(p)
asyncio.run(main())