import os
from time import monotonic, sleep
from uuid import UUID

import psycopg
from psycopg.rows import dict_row

from ticketing import storage
from ticketing.redis_locks import RedisSeatLocks, connect_redis

from .verify_day1 import payload, request, verification_event, verify


def verify_expired_lease(conn, client, event_id):
    short_locks = RedisSeatLocks(client, ttl_ms=200)
    expired = short_locks.try_acquire(event_id, 1)
    assert expired is not None
    deadline = monotonic() + 3
    while client.exists(expired.key):
        assert monotonic() < deadline, "Redis did not expire the lease"
        sleep(0.01)

    locks = RedisSeatLocks(client, ttl_ms=5000)
    replacement = locks.try_acquire(event_id, 1)
    assert replacement is not None and replacement.fence_token > expired.fence_token
    try:
        assert short_locks.release(expired) is False
        assert client.get(replacement.key) == replacement.owner
    finally:
        locks.release(replacement)

    winner = payload(1, "new-lock-holder")
    reserve_url = f"/events/{event_id}/reservations"
    winner_result = {**winner, "event_id": event_id, "status": "confirmed"}
    assert request("POST", reserve_url, winner) == (201, winner_result)

    # Resume the old holder at the same database write used by the API.
    stale = payload(1, "expired-lock-holder")
    try:
        with psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row) as stale_conn:
            storage.reserve(
                stale_conn,
                event_id,
                1,
                stale["user_id"],
                UUID(stale["request_id"]),
                fence_token=expired.fence_token,
            )
    except storage.StaleSeatLease:
        pass
    else:
        raise AssertionError("PostgreSQL accepted an expired holder with an older fence")

    assert request("GET", f"/reservations/{stale['request_id']}")[0] == 404
    assert request("GET", f"/reservations/{winner['request_id']}") == (200, winner_result)
    saved_fence, = conn.execute(
        "SELECT last_fence_token FROM seats WHERE event_id = %s AND seat_id = 1", (event_id,)
    ).fetchone()
    assert saved_fence > replacement.fence_token
    print("PASS: An expired holder cannot release its replacement's lease or write with an older fence")


def verify_lock_timeout(client, event_id):
    wait_ms = int(os.environ.get("REDIS_LOCK_WAIT_MS", "5000"))
    locks = RedisSeatLocks(client, ttl_ms=wait_ms + 5000)
    lease = locks.try_acquire(event_id, 2)
    assert lease is not None
    attempt = payload(2, "retry-after-contention")
    reserve_url = f"/events/{event_id}/reservations"
    try:
        assert request("POST", reserve_url, attempt) == (503, {"detail": "Timed out waiting for the seat lock"})
        assert request("GET", f"/reservations/{attempt['request_id']}")[0] == 404
    finally:
        locks.release(lease)
    assert request("POST", reserve_url, attempt) == (
        201,
        {**attempt, "event_id": event_id, "status": "confirmed"},
    )
    print("PASS: A timed-out request can retry with the same ID after the lease is released")


def main():
    if os.environ.get("RESERVATION_STRATEGY") != "redis":
        raise SystemExit("Start the API with RESERVATION_STRATEGY=redis before running this verifier")

    with (
        connect_redis(os.environ["REDIS_URL"]) as client,
        psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn,
    ):
        with verification_event(conn, "Redis reservation race", seat_count=3) as event_id:
            verify(conn, event_id)
        with verification_event(conn, "Redis lease expiry and timeout", seat_count=2) as event_id:
            verify_expired_lease(conn, client, event_id)
            verify_lock_timeout(client, event_id)


if __name__ == "__main__":
    main()
