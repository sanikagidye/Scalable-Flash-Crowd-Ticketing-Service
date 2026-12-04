import logging
from contextlib import contextmanager
from dataclasses import dataclass
from random import uniform
from time import monotonic, sleep
from uuid import uuid4

from redis import Redis
from redis.backoff import NoBackoff
from redis.exceptions import RedisError
from redis.retry import Retry


logger = logging.getLogger(__name__)
FENCE_COUNTER_KEY = "ticketing:fence-counter"

# Issue the fence in the same atomic operation that grants the seat lease.
ACQUIRE_SCRIPT = """
if redis.call('EXISTS', KEYS[1]) ~= 0 then
    return false
end
redis.call('INCR', KEYS[2])
redis.call('SET', KEYS[1], ARGV[1], 'NX', 'PX', ARGV[2])
return redis.call('GET', KEYS[2])
"""

RELEASE_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


class SeatLockTimeout(Exception):
    pass


@dataclass(frozen=True)
class SeatLease:
    key: str
    owner: str
    fence_token: int


def connect_redis(url: str) -> Redis:
    return Redis.from_url(
        url,
        decode_responses=True,
        socket_connect_timeout=1,
        socket_timeout=1,
        retry=Retry(NoBackoff(), 0),
    )


class RedisSeatLocks:
    def __init__(self, client: Redis, *, ttl_ms: int, wait_ms: int = 5000):
        if ttl_ms <= 0 or wait_ms <= 0:
            raise ValueError("Redis lock TTL and wait must be positive")
        self.client = client
        self.ttl_ms = ttl_ms
        self.wait_ms = wait_ms
        self.acquire_script = client.register_script(ACQUIRE_SCRIPT)
        self.release_script = client.register_script(RELEASE_SCRIPT)

    def try_acquire(self, event_id: int, seat_id: int) -> SeatLease | None:
        key = f"ticketing:seat-lock:{event_id}:{seat_id}"
        owner = uuid4().hex
        fence = self.acquire_script(keys=[key, FENCE_COUNTER_KEY], args=[owner, self.ttl_ms])
        if not fence:
            return None
        return SeatLease(key, owner, int(fence))

    def release(self, lease: SeatLease) -> bool:
        return bool(self.release_script(keys=[lease.key], args=[lease.owner]))

    @contextmanager
    def hold(self, event_id: int, seat_id: int):
        deadline = monotonic() + self.wait_ms / 1000
        delay = 0.005
        lease = self.try_acquire(event_id, seat_id)
        while lease is None:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise SeatLockTimeout("Timed out waiting for the seat lock")
            sleep(min(remaining, uniform(delay / 2, delay)))
            if monotonic() >= deadline:
                raise SeatLockTimeout("Timed out waiting for the seat lock")
            lease = self.try_acquire(event_id, seat_id)
            delay = min(delay * 2, 0.05)
        try:
            yield lease
        finally:
            try:
                self.release(lease)
            except RedisError:
                # The TTL will clear the lease. Preserve the booking result.
                logger.warning("Could not release Redis seat lock %s", lease.key, exc_info=True)
