import aio_pika
from aio_pika.abc import (
    AbstractRobustChannel,
    AbstractRobustConnection,
)

from app.config import settings
from app.infrastructure.rabbitmq.topology import (
    declare_rabbitmq_topology,
)


rabbitmq_connection: AbstractRobustConnection | None = None
rabbitmq_channel: AbstractRobustChannel | None = None


async def init_rabbitmq() -> None:
    global rabbitmq_connection, rabbitmq_channel

    rabbitmq_connection = await aio_pika.connect_robust(
        settings.RABBITMQ_URL
    )

    rabbitmq_channel = await rabbitmq_connection.channel(
        publisher_confirms=True,
    )

    await declare_rabbitmq_topology(rabbitmq_channel)


def get_rabbitmq_connection() -> AbstractRobustConnection:
    if rabbitmq_connection is None:
        raise RuntimeError("RabbitMQ connection is not initialized")

    return rabbitmq_connection


async def get_rabbitmq_channel() -> AbstractRobustChannel:
    if rabbitmq_channel is None:
        raise RuntimeError("RabbitMQ connection is not initialized")

    return rabbitmq_channel


async def close_rabbitmq() -> None:
    global rabbitmq_connection, rabbitmq_channel

    if rabbitmq_connection is not None:
        await rabbitmq_connection.close()

    rabbitmq_connection = None
    rabbitmq_channel = None
