import httpx
from app.config import settings


http_client: httpx.AsyncClient | None = None


async def init_http_client() -> None:
    global http_client

    http_client = httpx.AsyncClient(
        timeout=httpx.Timeout(settings.PROVIDER_TIMEOUT),
        limits=httpx.Limits(
            max_connections=500,
            max_keepalive_connections=100,
        ),
    )


def get_http_client() -> httpx.AsyncClient:
    if http_client is None:
        raise RuntimeError("HTTP client is not initialized")

    return http_client


async def close_http_client() -> None:
    global http_client

    if http_client is not None:
        await http_client.aclose()
        http_client = None
