from app.config import settings
from app.infrastructure.redis.connection import get_redis


class ProviderStateStore:

    def __init__(self):
        self.redis = None

    async def _redis(self):
        if self.redis is None:
            self.redis = await get_redis()

        return self.redis

    @staticmethod
    def _key(provider: str, suffix: str) -> str:
        return f"zohal:provider:{provider}:{suffix}"

    async def acquire(
        self,
        provider: str,
        max_concurrency: int,
        rpm: int,
    ) -> bool:
        redis = await self._redis()
        inflight_key = self._key(provider, "inflight")

        if settings.BENCHMARK_UNLIMITED:
            await redis.incr(inflight_key)
            return True

        # این اسکریپت ظرفیت، Circuit Breaker و Rate Limit
        # را به شکل اتمیک بررسی می‌کند.
        script = """
        if redis.call('EXISTS', KEYS[3]) == 1 then
            return 0
        end

        local current = tonumber(redis.call('GET', KEYS[1]) or '0')

        if current >= tonumber(ARGV[1]) then
            return 0
        end

        if tonumber(ARGV[2]) > 0 then
            local count = redis.call('INCR', KEYS[2])

            if count == 1 then
                redis.call('EXPIRE', KEYS[2], 60)
            end

            if count > tonumber(ARGV[2]) then
                redis.call('DECR', KEYS[2])
                return 0
            end
        end

        redis.call('INCR', KEYS[1])
        return 1
        """

        result = await redis.eval(
            script,
            3,
            inflight_key,
            self._key(provider, "rate"),
            self._key(provider, "circuit_open"),
            max_concurrency,
            rpm,
        )

        return bool(result)

    async def release(self, provider: str) -> None:
        redis = await self._redis()

        script = """
        local current = tonumber(redis.call('GET', KEYS[1]) or '0')

        if current > 0 then
            redis.call('DECR', KEYS[1])
        end

        return 1
        """

        await redis.eval(
            script,
            1,
            self._key(provider, "inflight"),
        )

    async def record_success(
        self,
        provider: str,
        latency_ms: float,
    ) -> None:
        redis = await self._redis()

        latency_key = self._key(provider, "avg_latency")
        failures_key = self._key(provider, "failures")

        script = """
        local old = tonumber(redis.call('GET', KEYS[1]))

        if old then
            local updated = old * 0.8 + tonumber(ARGV[1]) * 0.2
            redis.call('SET', KEYS[1], updated)
        else
            redis.call('SET', KEYS[1], ARGV[1])
        end

        if ARGV[2] == '1' then
            redis.call('DEL', KEYS[2], KEYS[3])
        end

        return 1
        """

        await redis.eval(
            script,
            3,
            latency_key,
            failures_key,
            self._key(provider, "circuit_open"),
            latency_ms,
            int(not settings.BENCHMARK_UNLIMITED),
        )

    async def record_failure(self, provider: str) -> None:
        if settings.BENCHMARK_UNLIMITED:
            return

        redis = await self._redis()

        failures_key = self._key(provider, "failures")
        circuit_key = self._key(provider, "circuit_open")

        script = """
        local failures = redis.call('INCR', KEYS[1])

        if failures == 1 then
            redis.call('EXPIRE', KEYS[1], 300)
        end

        if failures >= tonumber(ARGV[1]) then
            redis.call(
                'SET',
                KEYS[2],
                '1',
                'EX',
                tonumber(ARGV[2])
            )
        end

        return failures
        """

        await redis.eval(
            script,
            2,
            failures_key,
            circuit_key,
            settings.PROVIDER_FAILURE_THRESHOLD,
            settings.PROVIDER_CIRCUIT_BREAKER_TIMEOUT,
        )

    async def get_metrics(self, provider: str) -> dict:
        redis = await self._redis()

        keys = [
            self._key(provider, "inflight"),
            self._key(provider, "avg_latency"),
            self._key(provider, "circuit_open"),
        ]

        inflight, latency, circuit_open = await redis.mget(keys)

        return {
            "inflight": int(inflight or 0),
            "avg_latency": float(latency or 0),
            "circuit_open": circuit_open is not None,
        }
