from dataclasses import dataclass

from app.config import settings
from app.providers.client import ProviderClient
from app.providers.registry import ProviderRegistry
from app.providers.state import ProviderStateStore


class NoProviderAvailableError(Exception):
    pass


@dataclass
class ProviderConfig:
    max_concurrency: int
    rpm: int
    initial_latency: float


@dataclass
class ProviderLease:
    client: ProviderClient
    state: ProviderStateStore
    released: bool = False

    async def success(self, latency_ms: float) -> None:
        await self.state.record_success(
            self.client.name,
            latency_ms,
        )

    async def failure(self) -> None:
        await self.state.record_failure(self.client.name)

    async def release(self) -> None:
        if not self.released:
            await self.state.release(self.client.name)
            self.released = True

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self.release()


class ProviderRouter:

    def __init__(
        self,
        registry: ProviderRegistry,
        state: ProviderStateStore,
    ):
        self.registry = registry
        self.state = state

        self.configs = {
            "a": ProviderConfig(
                max_concurrency=settings.PROVIDER_A_MAX_CONCURRENCY,
                rpm=settings.PROVIDER_A_RPM,
                initial_latency=650,
            ),
            "b": ProviderConfig(
                max_concurrency=settings.PROVIDER_B_MAX_CONCURRENCY,
                rpm=settings.PROVIDER_B_RPM,
                initial_latency=5500,
            ),
            "c": ProviderConfig(
                max_concurrency=settings.PROVIDER_C_MAX_CONCURRENCY,
                rpm=settings.PROVIDER_C_RPM,
                initial_latency=5500,
            ),
        }

    async def select(
        self,
        exclude: set[str] | None = None,
    ) -> ProviderLease:

        exclude = exclude or set()
        candidates = []

        for client in self.registry.all():

            if client.name in exclude:
                continue

            config = self.configs[client.name]

            metrics = await self.state.get_metrics(
                client.name
            )

            if metrics["circuit_open"] and not settings.BENCHMARK_UNLIMITED:
                continue

            latency = (
                metrics["avg_latency"]
                or config.initial_latency
            )

            load_factor = (
                1 + metrics["inflight"] / config.max_concurrency
            )

            score = latency * load_factor

            candidates.append(
                (score, client, config)
            )

        candidates.sort(key=lambda item: item[0])

        for _, client, config in candidates:

            acquired = await self.state.acquire(
                provider=client.name,
                max_concurrency=config.max_concurrency,
                rpm=config.rpm,
            )

            if acquired:
                return ProviderLease(
                    client=client,
                    state=self.state,
                )

        raise NoProviderAvailableError(
            "No provider is currently available"
        )
