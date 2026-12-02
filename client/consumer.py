import asyncio
from broker.protocol import encode_message, read_length, read_message
import time
import json
import random

MAX_ATTEMPT = 5
BACKOFF = 2
JITTER = 3

class FailedFetch(Exception):
    pass
class FailedCommit(Exception):
    pass

class Consumer:
    def __init__(self):
        self.reader = None
        self.writer = None

    async def connect(self):
        self.reader, self.writer = await asyncio.open_connection('127.0.0.1', 8888)
        print("Consumer Connected!")

    async def subscribe(self,topic):
        timestamp = time.time()
        message = {"topic":topic, "timestamp":timestamp, "payload":"Subscribed!", "type":"subscribe"}
        encoded_message = encode_message(message)
        self.writer.write(encoded_message)
        await self.writer.drain()

    async def receive(self):
        length = await read_length(self.reader)
        data = await read_message(self.reader,length)
        return(data)
    
    async def _fetch_once(self, topic, consumer_id):
        message = {"type": "fetch", "topic": topic, "consumer_id": consumer_id}
        self.writer.write(encode_message(message))
        await self.writer.drain()
        return await self.receive()

    async def fetch(self, topic, consumer_id):
        for attempt in range (MAX_ATTEMPT):
            try:
                if self.writer is None:
                    await self.connect()
                return await self._fetch_once(topic, consumer_id)
            except (asyncio.IncompleteReadError, ConnectionError, json.JSONDecodeError, UnicodeDecodeError) as e:
                last_error = e
                await self.close()  
                await asyncio.sleep(BACKOFF * 2 ** attempt + random.uniform(0, JITTER))
                print(f"attempt {attempt} failed: {e!r}")  
        raise FailedFetch("Retry limit reached") from last_error

    async def commit(self, topic, consumer_id, offset):
        message = {"type": "commit", "topic": topic, "consumer_id": consumer_id, "offset": offset}
        for attempt in range (MAX_ATTEMPT):
            try:
                if self.writer is None:
                    await self.connect()
                self.writer.write(encode_message(message))
                await self.writer.drain()
                return
            except (ConnectionError) as e:
                last_error = e
                await self.close()  
                await asyncio.sleep(BACKOFF * 2 ** attempt + random.uniform(0, JITTER))
        raise FailedCommit("Could not commit") from last_error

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