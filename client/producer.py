import asyncio
import time
from broker.protocol import encode_message, read_length, read_message
import uuid
import random
import json

MAX_ATTEMPT = 6
ATTEMPT_TIME = 5
BACKOFF = 10
JITTER = 1

class FailedPublish(Exception):
    pass


class Producer:
    def __init__(self):
        self.writer = None
        self.reader = None

    async def connect(self):
        self.reader, self.writer = await asyncio.open_connection('127.0.0.1', 8888)
        print("Producer Connected!")

    async def publish_once(self,encoded_message):
        self.writer.write(encoded_message)
        print("Sent")
        await self.writer.drain()
        length = await read_length(self.reader)
        return await read_message(self.reader, length)

    async def publish(self,topic,payload, id=None):
        timestamp = time.time()
        message = {"topic": topic, "timestamp": timestamp, "payload": payload, "type": "publish", "id": id or uuid.uuid4().hex}
        encoded_message = encode_message(message)
        for attempt in range (MAX_ATTEMPT):
            try:
                if self.writer is None:
                    await self.connect()
                return await asyncio.wait_for(self.publish_once(encoded_message), ATTEMPT_TIME)
            except (asyncio.IncompleteReadError, ConnectionError, json.JSONDecodeError, UnicodeDecodeError, asyncio.TimeoutError) as e:
                last_error = e
                await self.close()
                print(f"attempt {attempt} failed: {e!r}") 
                await asyncio.sleep(BACKOFF + random.uniform(0, JITTER))
        raise FailedPublish("Retry limit reached") from last_error
        
    async def close(self):
        if self.writer is not None:
            try:
                self.writer.close()
                await self.writer.wait_closed()
            except(asyncio.IncompleteReadError, ConnectionError):
                pass
            finally:
                self.writer = None
                self.reader = None