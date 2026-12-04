from uuid import UUID

from psycopg import Connection
from psycopg.rows import DictRow


class RequestIdConflict(Exception):
    pass


class StaleSeatLease(Exception):
    pass


def list_seats(conn: Connection[DictRow], event_id: int) -> list[DictRow] | None:
    event = conn.execute("SELECT 1 FROM events WHERE event_id = %s", (event_id,)).fetchone()
    if event is None:
        return None
    return conn.execute(
        """
        SELECT seats.seat_id, reservation_requests.request_id IS NULL AS available
        FROM seats
        LEFT JOIN reservation_requests
            ON reservation_requests.event_id = seats.event_id
            AND reservation_requests.seat_id = seats.seat_id
            AND reservation_requests.status = 'confirmed'
        WHERE seats.event_id = %s
        ORDER BY seats.seat_id
        """,
        (event_id,),
    ).fetchall()


def get_reservation(
    conn: Connection[DictRow], request_id: UUID, *, lock: bool = False
) -> DictRow | None:
    query = """
        SELECT request_id, event_id, seat_id, user_id, status
        FROM reservation_requests
        WHERE request_id = %s
    """
    if lock:
        query += " FOR NO KEY UPDATE"
    return conn.execute(query, (request_id,)).fetchone()


def register_request(
    conn: Connection[DictRow], event_id: int, seat_id: int, user_id: str, request_id: UUID
) -> DictRow | None:
    inserted = conn.execute(
        """
        INSERT INTO reservation_requests (request_id, event_id, seat_id, user_id, status)
        SELECT %s, event_id, seat_id, %s, 'pending'
        FROM seats
        WHERE event_id = %s AND seat_id = %s
        ON CONFLICT (request_id) DO NOTHING
        RETURNING request_id, event_id, seat_id, user_id, status
        """,
        (request_id, user_id, event_id, seat_id),
    ).fetchone()
    if inserted is not None:
        return inserted

    existing = get_reservation(conn, request_id, lock=True)
    if existing is not None and (existing["event_id"], existing["seat_id"], existing["user_id"]) != (
        event_id, seat_id, user_id
    ):
        raise RequestIdConflict("request_id already belongs to a different reservation")
    return existing


def reserve(
    conn: Connection[DictRow],
    event_id: int,
    seat_id: int,
    user_id: str,
    request_id: UUID,
    *,
    fence_token: int | None = None,
) -> DictRow | None:
    request = register_request(conn, event_id, seat_id, user_id, request_id)
    return _decide_reservation(conn, request, fence_token=fence_token)


def complete_queued_request(conn: Connection[DictRow], request_id: UUID) -> DictRow | None:
    request = get_reservation(conn, request_id, lock=True)
    return _decide_reservation(conn, request)


def _decide_reservation(
    conn: Connection[DictRow], request: DictRow | None, *, fence_token: int | None = None
) -> DictRow | None:
    if request is None or request["status"] != "pending":
        return request
    event_id = request["event_id"]
    seat_id = request["seat_id"]

    if fence_token is None:
        # Preserve the database guard for direct and queued decisions.
        conn.execute(
            """
            SELECT 1 FROM seats
            WHERE event_id = %s AND seat_id = %s
            FOR NO KEY UPDATE
            """,
            (event_id, seat_id),
        )
    else:
        # S2 records the fence in the same transaction as the reservation decision.
        updated = conn.execute(
            """
            UPDATE seats SET last_fence_token = %s
            WHERE event_id = %s AND seat_id = %s AND last_fence_token < %s
            RETURNING 1
            """,
            (fence_token, event_id, seat_id, fence_token),
        ).fetchone()
        if updated is None:
            raise StaleSeatLease("The seat has already accepted a newer fencing token")

    return conn.execute(
        """
        UPDATE reservation_requests
        SET status = CASE WHEN EXISTS (
            SELECT 1 FROM reservation_requests
            WHERE event_id = %s AND seat_id = %s AND status = 'confirmed'
        ) THEN 'rejected' ELSE 'confirmed' END
        WHERE request_id = %s
        RETURNING request_id, event_id, seat_id, user_id, status
        """,
        (event_id, seat_id, request["request_id"]),
    ).fetchone()
