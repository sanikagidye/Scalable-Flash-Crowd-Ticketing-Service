import asyncio
import os
from collections import Counter
from time import monotonic, sleep
from uuid import UUID

import aio_pika
import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from ticketing import storage
from ticketing.reservation_queue import connect_broker
from ticketing.worker import handle_delivery, process_request

from .invariants import check_reservations
from .verify_day1 import RACE_SIZE, payload, request, submit_concurrently, verification_event


def poll_reservation(attempt, event_id, deadline):
    url = f"/reservations/{attempt['request_id']}"
    while monotonic() < deadline:
        code, result = request("GET", url)
        assert code == 200, result
        assert result == {**attempt, "event_id": event_id, "status": result["status"]}, result
        if result["status"] in {"confirmed", "rejected"}:
            return result
        assert result["status"] == "pending", result
        sleep(0.03)
    raise AssertionError(f"Request {attempt['request_id']} did not reach a final decision")


def verify_race(conn, event_id):
    reserve_url = f"/events/{event_id}/reservations"
    assert request("GET", "/health") == (200, {"status": "ok"})
    assert request("POST", reserve_url, payload(3, "missing-seat"))[0] == 404
    attempts = [payload(1, f"queue-customer-{index}") for index in range(RACE_SIZE)]
    for attempt, result in zip(attempts, submit_concurrently(reserve_url, attempts), strict=True):
        assert result == (202, {**attempt, "event_id": event_id, "status": "pending"}), result

    deadline = monotonic() + 15
    outcomes = [poll_reservation(attempt, event_id, deadline) for attempt in attempts]
    counts = Counter(result["status"] for result in outcomes)
    assert counts == {"confirmed": 1, "rejected": RACE_SIZE - 1}, counts
    print(f"PASS: {RACE_SIZE} requests accepted with 202; polling found one winner")

    repeat = payload(2, "queue-retry")
    pending = (202, {**repeat, "event_id": event_id, "status": "pending"})
    confirmed = (201, {**repeat, "event_id": event_id, "status": "confirmed"})
    duplicate_results = submit_concurrently(reserve_url, [repeat] * 8)
    assert pending in duplicate_results and all(result in (pending, confirmed) for result in duplicate_results)
    assert poll_reservation(repeat, event_id, monotonic() + 15) == confirmed[1]
    assert request("POST", reserve_url, repeat) == confirmed
    assert request("POST", reserve_url, {**repeat, "seat_id": 1})[0] == 409
    check_reservations(conn, event_id, [*outcomes, confirmed[1]])


async def verify_redelivery(event_id):
    database_url = os.environ["DATABASE_URL"]
    attempt = payload(1, "redelivered-booking")
    request_id = UUID(attempt["request_id"])
    with psycopg.connect(database_url, row_factory=dict_row) as conn:
        saved = storage.register_request(conn, event_id, 1, attempt["user_id"], request_id)
        assert saved["status"] == "pending"

    connection = await connect_broker(os.environ["RABBITMQ_URL"])
    async with connection:
        channel = await connection.channel()
        queue = await channel.declare_queue(exclusive=True, auto_delete=True)
        await channel.default_exchange.publish(
            aio_pika.Message(attempt["request_id"].encode("ascii")), routing_key=queue.name,
        )
        first = await queue.get(timeout=5)
        assert first is not None and not first.redelivered
        with ConnectionPool(database_url, kwargs={"row_factory": dict_row}, min_size=1, max_size=1, open=False) as pool:
            committed = process_request(pool, request_id)
            assert committed["status"] == "confirmed"
            # Put the delivery back after commit, as if the worker lost its acknowledgement.
            await first.nack(requeue=True)
            redelivery = await queue.get(timeout=5)
            assert redelivery is not None and redelivery.redelivered
            await handle_delivery(redelivery, pool=pool)
            with pool.connection() as conn:
                assert storage.get_reservation(conn, request_id) == committed
            assert redelivery.processed
    print("PASS: RabbitMQ redelivered a committed request and the worker kept the same booking")


def main():
    if os.environ.get("RESERVATION_STRATEGY") != "queue":
        raise SystemExit("Start the API with RESERVATION_STRATEGY=queue before running this verifier")
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
        with verification_event(conn, "Queue reservation race", seat_count=2) as event_id:
            verify_race(conn, event_id)
        with verification_event(conn, "Queue redelivery", seat_count=1) as event_id:
            asyncio.run(verify_redelivery(event_id))


if __name__ == "__main__":
    main()
