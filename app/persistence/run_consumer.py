import asyncio
import logging

from app.infrastructure.database.connection import engine
from app.infrastructure.rabbitmq.connection import (
    close_rabbitmq,
    init_rabbitmq,
)
from app.persistence.consumer import consume_events


logging.basicConfig(level=logging.INFO)


async def main() -> None:
    await init_rabbitmq()

    try:
        await consume_events()
    finally:
        await close_rabbitmq()
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
