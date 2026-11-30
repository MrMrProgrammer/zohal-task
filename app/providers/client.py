import httpx

from app.providers.exceptions import (
    ProviderError,
    ProviderRateLimitError,
    ProviderTimeoutError,
    ProviderUnavailableError,
)


class ProviderClient:

    def __init__(
        self,
        name: str,
        url: str,
        http_client: httpx.AsyncClient,
    ):
        self.name = name
        self.url = url
        self.http_client = http_client

    async def process(
        self,
        payload: dict,
        request_id: str,
    ) -> dict:

        try:
            response = await self.http_client.post(
                self.url,
                json=payload,
                headers={
                    "X-Request-ID": request_id,
                },
            )

            if response.status_code == 429:
                raise ProviderRateLimitError(
                    provider=self.name,
                    message="Provider rate limit exceeded",
                    status_code=429,
                )

            if response.status_code >= 500:
                raise ProviderUnavailableError(
                    provider=self.name,
                    message="Provider server error",
                    status_code=response.status_code,
                )

            response.raise_for_status()

            return response.json()

        except httpx.TimeoutException as exc:
            raise ProviderTimeoutError(
                provider=self.name,
                message="Provider request timed out",
            ) from exc

        except httpx.RequestError as exc:
            raise ProviderUnavailableError(
                provider=self.name,
                message=str(exc),
            ) from exc

        except httpx.HTTPStatusError as exc:
            raise ProviderError(
                provider=self.name,
                message=str(exc),
                status_code=exc.response.status_code,
            ) from exc
