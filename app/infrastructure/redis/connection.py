from redis.asyncio import Redis, BlockingConnectionPool
from app.config import settings


redis_client: Redis | None = None


async def init_redis() -> None:
    global redis_client

    pool = BlockingConnectionPool.from_url(
        settings.REDIS_URL,
        encoding="utf-8",
        decode_responses=True,
        max_connections=100,
        timeout=5,
    )

    redis_client = Redis(connection_pool=pool)

    await redis_client.ping()


async def get_redis() -> Redis:
    if redis_client is None:
        raise RuntimeError("Redis connection is not initialized")

    return redis_client


async def close_redis() -> None:
    global redis_client

    if redis_client is not None:
        await redis_client.aclose()
        redis_client = None
