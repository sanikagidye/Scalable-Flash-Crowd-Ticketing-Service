import asyncio
import logging
import os
import signal
from functools import partial
from pathlib import Path
from uuid import UUID

from psycopg import OperationalError
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from . import storage
from .reservation_queue import QUEUE_NAMES, connect_broker, declare_partition


logger = logging.getLogger(__name__)
READY_FILE = Path("/tmp/ticketing-worker-ready")


def process_request(pool, request_id):
    with pool.connection() as conn:
        return storage.complete_queued_request(conn, request_id)


async def handle_delivery(message, *, pool):
    try:
        request_id = UUID(message.body.decode("ascii"))
    except ValueError:
        logger.warning("Discarding a reservation message with an invalid request ID")
        await message.reject(requeue=False)
        return

    try:
        result = await asyncio.to_thread(process_request, pool, request_id)
    except OperationalError:
        logger.warning("Database unavailable while processing request %s", request_id)
        await asyncio.sleep(0.25)
        await message.nack(requeue=True)
        return
    except Exception:
        logger.exception("Error while processing queued request %s", request_id)
        await asyncio.sleep(1)
        await message.nack(requeue=True)
        return

    if result is None:
        logger.warning("Discarding a message for missing request %s", request_id)
        await message.reject(requeue=False)
        return
    await message.ack()


async def main():
    READY_FILE.unlink(missing_ok=True)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    pool = ConnectionPool(
        os.environ["DATABASE_URL"], kwargs={"row_factory": dict_row, "connect_timeout": 5},
        min_size=1, max_size=len(QUEUE_NAMES), timeout=10, open=False,
    )
    try:
        pool.open(wait=True, timeout=15)
        connection = await connect_broker(os.environ["RABBITMQ_URL"])
        async with connection:
            for name in QUEUE_NAMES:
                channel = await connection.channel(publisher_confirms=False)
                await channel.set_qos(prefetch_count=1)
                queue = await declare_partition(channel, name)
                await queue.consume(partial(handle_delivery, pool=pool))
            READY_FILE.touch()
            logger.info("Consuming reservations from %s partitions", len(QUEUE_NAMES))
            await stop.wait()
    finally:
        READY_FILE.unlink(missing_ok=True)
        pool.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
