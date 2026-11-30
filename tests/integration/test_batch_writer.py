import uuid
from datetime import datetime, timezone

import pytest
from sqlalchemy import select, func

from app.persistence.batch_writer import write_batch
from app.persistence.models import (
    Request,
    Response,
    ProcessedEvent,
)


@pytest.mark.asyncio
async def test_write_request_events():
    request_id = str(uuid.uuid4())

    received_event = {
        "event_id": str(uuid.uuid4()),
        "event_type": "request.received",
        "request_id": request_id,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "data": {
            "payload": {
                "amount": 150000,
                "currency": "IRR",
            }
        },
    }

    completed_event = {
        "event_id": str(uuid.uuid4()),
        "event_type": "request.completed",
        "request_id": request_id,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "data": {
            "provider": "a",
            "response_payload": {
                "status": "approved",
            },
            "success": True,
            "status_code": 200,
            "total_latency_ms": 800,
            "attempts": [
                {
                    "provider": "a",
                    "attempt_number": 1,
                    "status": "success",
                    "status_code": 200,
                    "latency_ms": 800,
                    "error_message": None,
                }
            ],
        },
    }

    await write_batch([
        received_event,
        completed_event,
    ])

    from app.infrastructure.database.connection import (
        async_session_factory,
    )

    async with async_session_factory() as session:
        request = await session.get(
            Request,
            uuid.UUID(request_id),
        )

        response = await session.get(
            Response,
            uuid.UUID(request_id),
        )

        assert request is not None
        assert request.payload["amount"] == 150000

        assert response is not None
        assert response.success is True

        event_count = await session.scalar(
            select(func.count())
            .select_from(ProcessedEvent)
            .where(
                ProcessedEvent.event_id.in_([
                    uuid.UUID(received_event["event_id"]),
                    uuid.UUID(completed_event["event_id"]),
                ])
            )
        )

        assert event_count == 2

    await write_batch([received_event, completed_event])

    async with async_session_factory() as session:
        event_count = await session.scalar(
            select(func.count())
            .select_from(ProcessedEvent)
            .where(
                ProcessedEvent.event_id.in_([
                    received_event["event_id"],
                    completed_event["event_id"],
                ])
            )
        )

        assert event_count == 2

        request_count = await session.scalar(
            select(func.count())
            .select_from(Request)
            .where(Request.request_id == uuid.UUID(request_id))
        )

        assert request_count == 1
