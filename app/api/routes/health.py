import logging

from fastapi import APIRouter, HTTPException
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from app.infrastructure.database.connection import engine
from app.infrastructure.redis.connection import get_redis
from app.infrastructure.rabbitmq.connection import get_rabbitmq_channel

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/health", tags=["Health"])


@router.get("/database")
async def database_health():
    try:
        async with engine.connect() as connection:
            result = await connection.execute(text("SELECT 1"))
            value = result.scalar_one()

        return {
            "status": "ok",
            "database": "connected",
            "test_query": value,
        }

    except SQLAlchemyError:
        logger.exception("Database health check failed")

        raise HTTPException(
            status_code=503,
            detail={
                "status": "error",
                "database": "unavailable",
            },
        )


@router.get("/redis")
async def redis_health():
    try:
        redis = await get_redis()
        result = await redis.ping()

        return {
            "status": "ok",
            "redis": "connected",
            "ping": result,
        }

    except Exception:
        logger.exception("Redis health check failed")

        raise HTTPException(
            status_code=503,
            detail={
                "status": "error",
                "redis": "unavailable",
            },
        )


@router.get("/rabbitmq")
async def rabbitmq_health():
    try:
        channel = await get_rabbitmq_channel()

        is_open = not channel.is_closed

        if not is_open:
            raise RuntimeError("RabbitMQ channel is closed")

        return {
            "status": "ok",
            "rabbitmq": "connected",
            "channel_open": is_open,
        }

    except Exception:
        logger.exception("RabbitMQ health check failed")

        raise HTTPException(
            status_code=503,
            detail={
                "status": "error",
                "rabbitmq": "unavailable",
            },
        )
