import asyncio
from broker.protocol import encode_message, read_length, read_message
from broker.topic import TopicManager
from broker.log import load_indexes, indexes, store_position
import re
from broker.log import read_entry, load_positions, POSITIONS_PATH
import os
import json
import time

MAX_FRAME = 1_048_576
DEDUPE_EXPIRY = 120
MIN_ID_LEN = 4
MAX_ID_LEN = 36

async def send_error(writer, reason):
    writer.write(encode_message({"type": "Error", "reason": reason}))
    await writer.drain()

class Broker:
    def __init__(self, manager):
        self.manager = manager
        self.positions = {}
        self.seen = {}

    async def handle_client(self,reader,writer):
        manager = self.manager
        try:
            while True:
                try:
                    length = await read_length(reader)
                    if length > MAX_FRAME:
                        await send_error(writer, "Exceeded length limit")
                        break
                    data = await read_message(reader,length)
                except asyncio.IncompleteReadError:
                    print("Disconnected")
                    break
                except (json.JSONDecodeError, UnicodeDecodeError):
                    await send_error(writer, "invalid body")
                    continue

                try:
                    topic = data["topic"]
                    pattern = r"[a-z0-9_-]{1,64}"
                    if not re.fullmatch(pattern, topic):
                        raise ValueError()
                except ValueError:
                    await send_error(writer, "Invalid topic")
                    continue
                except KeyError as e:
                    await send_error(writer, f"missing field: {e}")
                    continue
                except TypeError:
                    await send_error(writer, "Invalid format")
                    continue
                print(f"Received: {data}")

                try:
                    if data["type"] == "publish":
                        published_id = data["id"]
                        payload = data["payload"]
                        if not isinstance(published_id, str) or not MIN_ID_LEN <= len(published_id) <= MAX_ID_LEN:
                            await send_error(writer, "Invalid ID")
                            continue
                        key = (topic, published_id)
                        entry = self.seen.get(key)
                        if entry is not None and time.monotonic() - entry[1] < DEDUPE_EXPIRY:
                            ack = {"type": "PublishAck", "topic": topic, "id": published_id}
                            writer.write(encode_message(ack))
                            await writer.drain()
                        else:
                            stored_offset = await manager.publish(topic, payload)
                            self.seen[key] = (stored_offset, time.monotonic())
                            ack = {"type": "PublishAck", "topic": topic, "id": published_id}
                            writer.write(encode_message(ack))
                            await writer.drain()

                    elif data["type"] == "fetch":
                        consumer_id = data["consumer_id"]
                        if not isinstance(consumer_id, str):
                            await send_error(writer, "Invalid consumer id")
                            continue
                        last = self.positions.get((consumer_id,topic),-1)
                        offset = last + 1
                        path = os.path.join("logs", topic + ".log")
                        body = read_entry(path, indexes.get(topic, []), offset)
                        if body is None:
                            reply = {"type": "NothingYet", "topic": topic}
                            writer.write(encode_message(reply))
                            await writer.drain()
                        else:
                            reply = {"type": "FetchReply", "topic": topic, "offset": offset, "payload": json.loads(body)}
                            writer.write(encode_message(reply))
                            await writer.drain()

                    elif data["type"] == "commit":
                        consumer_id = data["consumer_id"]
                        offset = data["offset"]
                        if not isinstance(consumer_id, str) or not isinstance(offset, int) or isinstance(offset, bool) or offset < 0:
                            await send_error(writer, "Invalid type")
                            continue
                        store_position(consumer_id, topic, offset)
                        self.positions[(consumer_id, topic)] = offset 
                    
                    else:
                        await send_error(writer, "Data type error")
                except KeyError as e:
                    await send_error(writer, f"missing field: {e}")
                    continue
                except TypeError:
                    await send_error(writer, "Invalid format")
                    continue
        finally:
            writer.close()  

async def main():
    manager = TopicManager()
    broker = Broker(manager)
    broker.positions = load_positions(POSITIONS_PATH)
    load_indexes("logs")
    server = await asyncio.start_server(broker.handle_client, '127.0.0.1', 8888)
    async with server:
        await server.serve_forever()
if __name__ == "__main__":
    asyncio.run(main())