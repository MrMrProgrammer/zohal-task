import json
from datetime import datetime, timezone
from uuid import uuid4

import aio_pika

from app.infrastructure.rabbitmq.connection import (
    get_rabbitmq_channel,
)

QUEUE_NAME = "request_events"


async def publish_event(
    event_type: str,
    request_id: str,
    data: dict,
) -> str:
    channel = await get_rabbitmq_channel()

    event_id = str(uuid4())

    event = {
        "event_id": event_id,
        "event_type": event_type,
        "request_id": request_id,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "data": data,
    }

    message = aio_pika.Message(
        body=json.dumps(event).encode("utf-8"),
        content_type="application/json",
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        message_id=event_id,
        correlation_id=request_id,
    )

    await channel.default_exchange.publish(
        message,
        routing_key=QUEUE_NAME,
        mandatory=True,
    )

    return event_id
