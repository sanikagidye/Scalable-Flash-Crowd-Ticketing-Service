import asyncio
import os
from contextlib import asynccontextmanager, nullcontext
from typing import Annotated, Literal
from uuid import UUID

from fastapi import FastAPI, HTTPException, Path, Request, Response, status
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from psycopg import OperationalError
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from pydantic import BaseModel, Field, StringConstraints
from redis.exceptions import RedisError

from . import storage
from .redis_locks import RedisSeatLocks, SeatLockTimeout, connect_redis
from .reservation_queue import (
    QUEUE_NAMES, BrokerUnavailable, connect_broker, declare_partition, publish_request,
)


EventId = Annotated[int, Path(gt=0, le=2_147_483_647)]
SeatId = Annotated[int, Field(gt=0, le=2_147_483_647)]
UserId = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)]


class ReservationInput(BaseModel):
    seat_id: SeatId
    user_id: UserId
    request_id: UUID


class Reservation(ReservationInput):
    event_id: int
    status: Literal["pending", "confirmed", "rejected"]


class Seat(BaseModel):
    seat_id: int
    available: bool


@asynccontextmanager
async def lifespan(app: FastAPI):
    strategy = os.environ.get("RESERVATION_STRATEGY", "postgres")
    if strategy not in {"postgres", "redis", "queue"}:
        raise ValueError("RESERVATION_STRATEGY must be postgres, redis, or queue")

    pool = ConnectionPool(
        os.environ["DATABASE_URL"],
        kwargs={"row_factory": dict_row, "connect_timeout": 5},
        min_size=1,
        max_size=10,
        timeout=10,
        open=False,
    )
    redis_client = None
    broker = None
    try:
        app.state.seat_locks = None
        app.state.queue_channel = None
        if strategy == "redis":
            redis_client = connect_redis(os.environ["REDIS_URL"])
            app.state.seat_locks = RedisSeatLocks(
                redis_client,
                ttl_ms=int(os.environ.get("REDIS_LOCK_TTL_MS", "3000")),
                wait_ms=int(os.environ.get("REDIS_LOCK_WAIT_MS", "5000")),
            )
        if strategy == "queue":
            broker = await connect_broker(os.environ["RABBITMQ_URL"])
            channel = await broker.channel(publisher_confirms=True, on_return_raises=True)
            for name in QUEUE_NAMES:
                await declare_partition(channel, name)
            app.state.queue_channel = channel
        pool.open(wait=True, timeout=15)
        app.state.pool = pool
        yield
    finally:
        pool.close()
        if redis_client is not None:
            redis_client.close()
        if broker is not None:
            await broker.close()


app = FastAPI(title="Flash-Crowd Ticketing Service", lifespan=lifespan)


@app.exception_handler(OperationalError)
async def database_unavailable(_request: Request, _exc: OperationalError):
    return JSONResponse(status_code=503, content={"detail": "Database unavailable"})


@app.exception_handler(RedisError)
async def lock_store_unavailable(_request: Request, _exc: RedisError):
    return JSONResponse(
        status_code=503, content={"detail": "Redis lock store unavailable"}, headers={"Retry-After": "1"}
    )


@app.exception_handler(BrokerUnavailable)
async def broker_unavailable(_request: Request, exc: BrokerUnavailable):
    return JSONResponse(status_code=503, content={"detail": str(exc)}, headers={"Retry-After": "1"})


def check_storage(request: Request):
    with request.app.state.pool.connection() as conn:
        conn.execute("SELECT 1")
    if request.app.state.seat_locks is not None:
        request.app.state.seat_locks.client.ping()


@app.get("/health")
async def health(request: Request):
    await run_in_threadpool(check_storage, request)
    channel = request.app.state.queue_channel
    if channel is not None:
        try:
            await asyncio.wait_for(channel.ready(), timeout=1)
        except TimeoutError as exc:
            raise BrokerUnavailable("RabbitMQ unavailable") from exc
    return {"status": "ok"}


@app.get("/events/{event_id}/seats", response_model=list[Seat])
def list_seats(event_id: EventId, request: Request):
    with request.app.state.pool.connection() as conn:
        seats = storage.list_seats(conn, event_id)
    if seats is None:
        raise HTTPException(status_code=404, detail="Event not found")
    return seats


def store_reservation(request: Request, event_id: int, payload: ReservationInput):
    pool = request.app.state.pool
    if request.app.state.queue_channel is not None:
        with pool.connection() as conn:
            return storage.register_request(conn, event_id, payload.seat_id, payload.user_id, payload.request_id)

    seat_locks = request.app.state.seat_locks
    lease_context = seat_locks.hold(event_id, payload.seat_id) if seat_locks else nullcontext()
    with lease_context as lease, pool.connection() as conn:
        return storage.reserve(
            conn,
            event_id,
            payload.seat_id,
            payload.user_id,
            payload.request_id,
            fence_token=lease.fence_token if lease is not None else None,
        )


@app.post(
    "/events/{event_id}/reservations",
    response_model=Reservation,
    status_code=status.HTTP_201_CREATED,
    responses={
        202: {"model": Reservation, "description": "Request accepted by the reservation queue"},
        409: {"description": "Seat already booked or request ID reused with different details"},
    },
)
async def reserve(event_id: EventId, payload: ReservationInput, request: Request, response: Response):
    try:
        reservation = await run_in_threadpool(store_reservation, request, event_id, payload)
    except storage.RequestIdConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except (SeatLockTimeout, storage.StaleSeatLease) as exc:
        raise HTTPException(status_code=503, detail=str(exc), headers={"Retry-After": "1"}) from exc
    if reservation is None:
        raise HTTPException(status_code=404, detail="Seat not found for this event")
    if reservation["status"] == "pending":
        # A retry republishes a pending request if a previous publish could not be confirmed.
        await publish_request(request.app.state.queue_channel, reservation)
        response.status_code = status.HTTP_202_ACCEPTED
        response.headers["Location"] = f"/reservations/{payload.request_id}"
    if reservation["status"] == "rejected":
        response.status_code = status.HTTP_409_CONFLICT
    return reservation


@app.get("/reservations/{request_id}", response_model=Reservation)
def get_reservation(request_id: UUID, request: Request):
    with request.app.state.pool.connection() as conn:
        reservation = storage.get_reservation(conn, request_id)
    if reservation is None:
        raise HTTPException(status_code=404, detail="Reservation request not found")
    return reservation
