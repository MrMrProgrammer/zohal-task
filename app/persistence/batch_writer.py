import uuid
from collections import defaultdict
from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert

from app.infrastructure.database.connection import async_session_factory
from app.persistence.models import (
    ProcessedEvent,
    ProviderAttempt,
    Request,
    Response,
)


def parse_datetime(value: str) -> datetime:
    return datetime.fromisoformat(value)


async def write_batch(events: list[dict[str, Any]]) -> None:
    if not events:
        return

    async with async_session_factory() as session:
        async with session.begin():

            event_rows = [
                {
                    "event_id": uuid.UUID(event["event_id"]),
                    "event_type": event["event_type"],
                }
                for event in events
            ]

            statement = (
                insert(ProcessedEvent)
                .values(event_rows)
                .on_conflict_do_nothing(
                    index_elements=["event_id"],
                )
                .returning(ProcessedEvent.event_id)
            )

            result = await session.execute(statement)

            inserted_ids = set(result.scalars().all())

            new_events = [
                event
                for event in events
                if uuid.UUID(event["event_id"]) in inserted_ids
            ]

            if not new_events:
                return

            received_rows = []
            completed_rows = []
            attempt_rows = []

            for event in new_events:
                event_type = event["event_type"]
                request_id = uuid.UUID(event["request_id"])
                data = event["data"]

                if event_type == "request.received":
                    received_rows.append({
                        "request_id": request_id,
                        "payload": data["payload"],
                        "received_at": parse_datetime(
                            event["occurred_at"]
                        ),
                    })

                elif event_type == "request.completed":
                    completed_rows.append({
                        "request_id": request_id,
                        "provider": data.get("provider"),
                        "response_payload": data.get("response_payload"),
                        "success": data["success"],
                        "status_code": data.get("status_code"),
                        "total_latency_ms": data.get("total_latency_ms"),
                        "completed_at": parse_datetime(
                            event["occurred_at"]
                        ),
                    })

                    for attempt in data.get("attempts", []):
                        attempt_rows.append({
                            "request_id": request_id,
                            **attempt,
                        })

                else:
                    raise ValueError(
                        f"Unknown event type: {event_type}"
                    )

            if received_rows:
                await session.execute(
                    insert(Request).values(received_rows)
                )

            if completed_rows:
                statement = insert(Response).values(completed_rows)

                await session.execute(
                    statement.on_conflict_do_update(
                        index_elements=["request_id"],
                        set_={
                            "provider": statement.excluded.provider,
                            "response_payload": statement.excluded.response_payload,
                            "success": statement.excluded.success,
                            "status_code": statement.excluded.status_code,
                            "total_latency_ms": statement.excluded.total_latency_ms,
                            "completed_at": statement.excluded.completed_at,
                        },
                    )
                )

            if attempt_rows:
                statement = insert(ProviderAttempt).values(attempt_rows)

                await session.execute(
                    statement.on_conflict_do_nothing(
                        index_elements=[
                            "request_id",
                            "attempt_number",
                        ],
                    )
                )
