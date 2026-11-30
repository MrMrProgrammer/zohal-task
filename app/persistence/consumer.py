
import asyncio
import json
import logging

import aio_pika

from app.infrastructure.rabbitmq.connection import (
    get_rabbitmq_connection,
)
from app.infrastructure.rabbitmq.topology import (
    QUEUE_NAME,
    DLQ_NAME,
    RETRY_QUEUES,
    declare_rabbitmq_topology,
)
from app.persistence.batch_writer import write_batch
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage


logger = logging.getLogger(__name__)

BATCH_SIZE = 100
BATCH_TIMEOUT = 0.5
MAX_RETRIES = 3


async def consume_events() -> None:
    connection = get_rabbitmq_connection()

    channel = await connection.channel(
        publisher_confirms=True,
    )

    await channel.set_qos(prefetch_count=BATCH_SIZE)
    await declare_rabbitmq_topology(channel)

    queue = await channel.declare_queue(
        QUEUE_NAME,
        durable=True,
    )

    incoming: asyncio.Queue[AbstractIncomingMessage] = asyncio.Queue()

    async def on_message(
        message: AbstractIncomingMessage,
    ) -> None:
        await incoming.put(message)

    consumer_tag = await queue.consume(on_message)

    logger.info(
        "RabbitMQ consumer started",
        extra={
            "queue": QUEUE_NAME,
            "batch_size": BATCH_SIZE,
            "batch_timeout": BATCH_TIMEOUT,
        },
    )

    loop = asyncio.get_running_loop()

    try:
        while True:
            batch: list[dict] = []
            messages: list[aio_pika.IncomingMessage] = []

            # Wait for the first message.
            try:
                first_message = await asyncio.wait_for(
                    incoming.get(),
                    timeout=BATCH_TIMEOUT,
                )
            except asyncio.TimeoutError:
                continue

            try:
                event = json.loads(first_message.body)

                if not isinstance(event, dict):
                    raise ValueError("Event must be a JSON object")

            except (
                json.JSONDecodeError,
                UnicodeDecodeError,
                ValueError,
            ) as exc:
                logger.exception("Invalid RabbitMQ message")

                await move_to_dlq(
                    channel,
                    first_message,
                    error=str(exc),
                )
                continue

            batch.append(event)
            messages.append(first_message)

            # Collect more messages until batch is full
            # or BATCH_TIMEOUT expires.
            deadline = loop.time() + BATCH_TIMEOUT

            while len(batch) < BATCH_SIZE:
                remaining = deadline - loop.time()

                if remaining <= 0:
                    break

                try:
                    message = await asyncio.wait_for(
                        incoming.get(),
                        timeout=remaining,
                    )
                except asyncio.TimeoutError:
                    break

                try:
                    event = json.loads(message.body)

                    if not isinstance(event, dict):
                        raise ValueError("Event must be a JSON object")

                except (
                    json.JSONDecodeError,
                    UnicodeDecodeError,
                    ValueError,
                ) as exc:
                    logger.exception("Invalid RabbitMQ message")

                    await move_to_dlq(
                        channel,
                        message,
                        error=str(exc),
                    )
                    continue

                batch.append(event)
                messages.append(message)

            await flush_batch(
                channel,
                batch,
                messages,
            )

    finally:
        await queue.cancel(consumer_tag)
        await channel.close()


async def publish_replacement(
    channel: AbstractChannel,
    message: aio_pika.IncomingMessage,
    routing_key: str,
    headers: dict,
) -> None:
    replacement = aio_pika.Message(
        body=message.body,
        content_type=message.content_type,
        content_encoding=message.content_encoding,
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        headers=headers,
        correlation_id=message.correlation_id,
        message_id=message.message_id,
        priority=message.priority,
    )

    # Publisher confirmation must succeed before ACKing the original.
    await channel.default_exchange.publish(
        replacement,
        routing_key=routing_key,
        mandatory=True,
    )

    await message.ack()


async def move_to_dlq(
    channel: AbstractChannel,
    message: aio_pika.IncomingMessage,
    error: str,
) -> None:
    headers = dict(message.headers or {})
    headers["x-last-error"] = error[:500]

    await publish_replacement(
        channel=channel,
        message=message,
        routing_key=DLQ_NAME,
        headers=headers,
    )

    logger.error(
        "Message moved to DLQ",
        extra={
            "message_id": message.message_id,
            "retry_count": headers.get("x-retry-count", 0),
        },
    )


async def retry_or_dlq(
    channel: AbstractChannel,
    message: aio_pika.IncomingMessage,
    error: Exception,
) -> None:
    headers = dict(message.headers or {})

    try:
        retry_count = int(headers.get("x-retry-count", 0))
    except (TypeError, ValueError):
        retry_count = 0

    if retry_count >= MAX_RETRIES:
        await move_to_dlq(
            channel,
            message,
            error=str(error),
        )
        return

    next_retry = retry_count + 1
    retry_config = RETRY_QUEUES[next_retry]

    headers["x-retry-count"] = next_retry
    headers["x-last-error"] = str(error)[:500]

    await publish_replacement(
        channel=channel,
        message=message,
        routing_key=retry_config["name"],
        headers=headers,
    )

    logger.warning(
        "Message scheduled for retry",
        extra={
            "message_id": message.message_id,
            "retry_count": next_retry,
            "retry_delay_ms": retry_config["ttl"],
        },
    )


async def flush_batch(
    channel: AbstractChannel,
    batch: list[dict],
    messages: list[aio_pika.IncomingMessage],
) -> None:
    if not batch:
        return

    try:
        await write_batch(batch)

    except Exception as exc:
        logger.exception(
            "Batch persistence failed",
            extra={"count": len(batch)},
        )

        for message in messages:
            await retry_or_dlq(
                channel=channel,
                message=message,
                error=exc,
            )

        return

    # Database transaction committed successfully.
    for message in messages:
        await message.ack()

    logger.info(
        "Batch persisted",
        extra={"count": len(batch)},
    )
