from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.config import settings
from app.infrastructure.database.connection import close_database
from app.infrastructure.rabbitmq.connection import (
    close_rabbitmq,
    init_rabbitmq,
)
from app.infrastructure.redis.connection import (
    close_redis,
    init_redis,
)
from app.api.routes.health import router as health_router
from app.infrastructure.http import (
    close_http_client,
    init_http_client,
)

from app.infrastructure.http import get_http_client
from app.providers.registry import ProviderRegistry
from app.providers.router import ProviderRouter
from app.providers.state import ProviderStateStore
from app.api.router import api_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        await init_http_client()
        await init_redis()
        await init_rabbitmq()

        registry = ProviderRegistry(get_http_client())
        state_store = ProviderStateStore()

        app.state.provider_router = ProviderRouter(
            registry=registry,
            state=state_store,
        )

        yield

    finally:
        await close_http_client()
        await close_rabbitmq()
        await close_redis()
        await close_database()


app = FastAPI(
    title=settings.APP_NAME,
    debug=settings.DEBUG,
    lifespan=lifespan,
)

app.include_router(api_router)


@app.get("/health")
async def health_check():
    return {"status": "ok"}
