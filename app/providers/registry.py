import httpx

from app.config import settings
from app.providers.client import ProviderClient


class ProviderRegistry:

    def __init__(self, http_client: httpx.AsyncClient):
        self.providers = {
            "a": ProviderClient(
                name="a",
                url=settings.PROVIDER_A_URL,
                http_client=http_client,
            ),
            "b": ProviderClient(
                name="b",
                url=settings.PROVIDER_B_URL,
                http_client=http_client,
            ),
            "c": ProviderClient(
                name="c",
                url=settings.PROVIDER_C_URL,
                http_client=http_client,
            ),
        }

    def get(self, name: str) -> ProviderClient:
        return self.providers[name]

    def all(self) -> list[ProviderClient]:
        return list(self.providers.values())
