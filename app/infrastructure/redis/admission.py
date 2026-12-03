import asyncio
import time
from uuid import uuid4

from app.config import settings
from app.infrastructure.redis.connection import get_redis


class AdmissionLimitExceeded(Exception):
    pass


class AdmissionController:
    KEY = "zohal:api:admission"

    def __init__(self):
        self.redis = None
        self.lease_id = str(uuid4())
        self.acquired = False

    async def _redis(self):
        if self.redis is None:
            self.redis = await get_redis()
        return self.redis

    async def _try_acquire(self) -> bool:
        redis = await self._redis()

        script = """
        local time = redis.call('TIME')
        local now = time[1] * 1000 + math.floor(time[2] / 1000)

        redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)

        local current = redis.call('ZCARD', KEYS[1])

        if current >= tonumber(ARGV[1]) then
            return 0
        end

        local expires_at = now + tonumber(ARGV[2])

        redis.call('ZADD', KEYS[1], 'NX', expires_at, ARGV[3])
        redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]) * 2)

        return 1
        """

        result = await redis.eval(
            script,
            1,
            self.KEY,
            settings.API_MAX_CONCURRENT_REQUESTS,
            settings.API_ADMISSION_LEASE_TTL * 1000,
            self.lease_id,
        )

        return bool(result)

    async def acquire(self) -> None:
        if settings.BENCHMARK_UNLIMITED:
            return

        deadline = time.monotonic() + settings.API_ADMISSION_WAIT_TIMEOUT

        while True:
            if await self._try_acquire():
                self.acquired = True
                return

            remaining = deadline - time.monotonic()

            if remaining <= 0:
                raise AdmissionLimitExceeded

            await asyncio.sleep(min(0.05, remaining))

    async def release(self) -> None:
        if not self.acquired:
            return

        redis = await self._redis()

        await redis.zrem(self.KEY, self.lease_id)
        self.acquired = False

    async def __aenter__(self):
        await self.acquire()
        return self

    async def __aexit__(self, exc_type, exc_value, traceback):
        await asyncio.shield(self.release())
