import asyncio
from zlib import crc32

import aio_pika
from aio_pika.abc import AbstractRobustChannel
from aio_pika.exceptions import AMQPException
from pamqp.commands import Basic
from psycopg.rows import DictRow


QUEUE_NAMES = tuple(f"ticketing.reservations.{partition}" for partition in range(4))


class BrokerUnavailable(Exception):
    pass


async def connect_broker(url):
    deadline = asyncio.get_running_loop().time() + 60
    while True:
        try:
            return await aio_pika.connect_robust(url, timeout=3)
        except (AMQPException, OSError, TimeoutError):
            if asyncio.get_running_loop().time() >= deadline:
                raise
            await asyncio.sleep(1)


async def declare_partition(channel, name):
    return await channel.declare_queue(name, durable=True, arguments={"x-single-active-consumer": True})


async def publish_request(channel: AbstractRobustChannel, request: DictRow):
    seat = f"{request['event_id']}:{request['seat_id']}".encode("ascii")
    queue_name = QUEUE_NAMES[crc32(seat) % len(QUEUE_NAMES)]
    message = aio_pika.Message(
        str(request["request_id"]).encode("ascii"),
        message_id=str(request["request_id"]),
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
    )
    try:
        async with asyncio.timeout(3):
            await channel.ready()
            confirmation = await channel.default_exchange.publish(message, routing_key=queue_name, mandatory=True)
    except (AMQPException, OSError, TimeoutError) as exc:
        raise BrokerUnavailable("RabbitMQ could not confirm the request. Retry with the same request ID.") from exc
    if not isinstance(confirmation, Basic.Ack):
        raise BrokerUnavailable("RabbitMQ declined the request. Retry with the same request ID.")
