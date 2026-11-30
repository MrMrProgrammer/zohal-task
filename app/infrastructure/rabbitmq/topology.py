import aio_pika


QUEUE_NAME = "request_events"
DLQ_NAME = "request_events.dlq"

RETRY_QUEUES = {
    1: {
        "name": "request_events.retry.1s",
        "ttl": 1_000,
    },
    2: {
        "name": "request_events.retry.5s",
        "ttl": 5_000,
    },
    3: {
        "name": "request_events.retry.15s",
        "ttl": 15_000,
    },
}


async def declare_rabbitmq_topology(channel) -> None:
    # Main queue
    await channel.declare_queue(
        QUEUE_NAME,
        durable=True,
    )

    # Retry queues
    for retry_config in RETRY_QUEUES.values():
        await channel.declare_queue(
            retry_config["name"],
            durable=True,
            arguments={
                "x-message-ttl": retry_config["ttl"],
                "x-dead-letter-exchange": "",
                "x-dead-letter-routing-key": QUEUE_NAME,
            },
        )

    # Dead Letter Queue
    await channel.declare_queue(
        DLQ_NAME,
        durable=True,
    )
