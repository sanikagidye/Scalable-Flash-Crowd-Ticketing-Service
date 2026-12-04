import json
import os
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Barrier
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

import psycopg


BASE_URL = os.environ.get("TICKETING_URL", "http://127.0.0.1:8000").rstrip("/")
RACE_SIZE = 100


def request(method, path, payload=None):
    body = json.dumps(payload).encode() if payload is not None else None
    call = Request(
        f"{BASE_URL}{path}",
        data=body,
        headers={"Content-Type": "application/json"},
        method=method,
    )
    try:
        response = urlopen(call, timeout=30)
    except HTTPError as exc:
        response = exc
    with response:
        return response.status, json.load(response)


def payload(seat_id, user_id):
    return {"seat_id": seat_id, "user_id": user_id, "request_id": str(uuid4())}


def submit_concurrently(path, attempts):
    starting_line = Barrier(len(attempts), timeout=15)

    def submit(attempt):
        starting_line.wait()
        return request("POST", path, attempt)

    with ThreadPoolExecutor(max_workers=len(attempts)) as executor:
        return list(executor.map(submit, attempts))


def verify(conn, event_id):
    seats_url = f"/events/{event_id}/seats"
    reserve_url = f"/events/{event_id}/reservations"
    assert request("GET", "/health") == (200, {"status": "ok"})
    assert request("GET", seats_url) == (
        200,
        [{"seat_id": seat_id, "available": True} for seat_id in range(1, 4)],
    )
    assert request("POST", reserve_url, payload(4, "missing-seat"))[0] == 404

    normal = payload(1, "regular-customer")
    normal_result = (201, {**normal, "event_id": event_id, "status": "confirmed"})
    assert request("POST", reserve_url, normal) == normal_result
    assert request("POST", reserve_url, normal) == normal_result
    assert request("GET", f"/reservations/{normal['request_id']}") == (200, normal_result[1])
    mismatched = request("POST", reserve_url, {**normal, "seat_id": 2})
    assert mismatched == (409, {"detail": "request_id already belongs to a different reservation"})

    attempts = [payload(2, f"customer-{index}") for index in range(RACE_SIZE)]
    race_results = submit_concurrently(reserve_url, attempts)
    race_counts = Counter(code for code, _ in race_results)
    assert race_counts == {201: 1, 409: RACE_SIZE - 1}, race_counts

    for attempt, (code, result) in zip(attempts, race_results, strict=True):
        status = "confirmed" if code == 201 else "rejected"
        assert result == {**attempt, "event_id": event_id, "status": status}, result
    rejected = next(result for code, result in race_results if code == 409)
    rejected_request = next(item for item in attempts if item["request_id"] == rejected["request_id"])
    assert request("POST", reserve_url, rejected_request) == (409, rejected)
    assert request("GET", f"/reservations/{rejected['request_id']}") == (200, rejected)

    duplicate = payload(3, "retrying-customer")
    duplicate_result = (201, {**duplicate, "event_id": event_id, "status": "confirmed"})
    assert submit_concurrently(reserve_url, [duplicate] * 8) == [duplicate_result] * 8
    assert request("GET", seats_url) == (
        200,
        [{"seat_id": seat_id, "available": False} for seat_id in range(1, 4)],
    )

    expected = {
        result["request_id"]: (result["seat_id"], result["user_id"], result["status"])
        for _, result in [normal_result, *race_results, duplicate_result]
    }
    actual = {
        str(request_id): (seat_id, user_id, status)
        for request_id, seat_id, user_id, status in conn.execute(
            """
            SELECT request_id, seat_id, user_id, status
            FROM reservation_requests
            WHERE event_id = %s
            """,
            (event_id,),
        ).fetchall()
    }
    assert actual == expected, "HTTP results and PostgreSQL records differ"
    print("PASS: Normal booking, status lookup, and idempotent retries")
    print(f"PASS: {RACE_SIZE} concurrent requests: {race_counts[201]} confirmed, {race_counts[409]} rejected")
    print(f"PASS: PostgreSQL matches all {len(actual)} attempts, with zero double-bookings")


def create_event(conn, name, seat_count):
    with conn.transaction():
        event_id, = conn.execute(
            "INSERT INTO events (name) VALUES (%s) RETURNING event_id",
            (name,),
        ).fetchone()
        conn.execute(
            "INSERT INTO seats (event_id, seat_id) SELECT %s, generate_series(1, %s)",
            (event_id, seat_count),
        )
    return event_id


@contextmanager
def verification_event(conn, name, seat_count):
    event_id = create_event(conn, name, seat_count)
    try:
        yield event_id
    finally:
        with conn.transaction():
            conn.execute("DELETE FROM reservation_requests WHERE event_id = %s", (event_id,))
            conn.execute("DELETE FROM seats WHERE event_id = %s", (event_id,))
            conn.execute("DELETE FROM events WHERE event_id = %s", (event_id,))


def main():
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
        with verification_event(conn, "Day 1 verification", seat_count=3) as event_id:
            verify(conn, event_id)


if __name__ == "__main__":
    main()
