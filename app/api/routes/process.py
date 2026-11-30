
import logging
import time
from uuid import uuid4
import asyncio

from fastapi import APIRouter, Body, HTTPException, Request, Response

from app.config import settings
from app.infrastructure.rabbitmq.publisher import publish_event
from app.providers.exceptions import ProviderError
from app.providers.router import NoProviderAvailableError

from app.infrastructure.redis.admission import (
    AdmissionController,
    AdmissionLimitExceeded,
)


logger = logging.getLogger(__name__)

router = APIRouter(tags=["Processing"])


async def publish_received_event(
    request_id: str,
    payload: dict,
) -> None:
    try:
        await publish_event(
            event_type="request.received",
            request_id=request_id,
            data={
                "payload": payload,
            },
        )
    except Exception as exc:
        logger.exception(
            "Failed to publish request.received",
            extra={"request_id": request_id},
        )

        raise HTTPException(
            status_code=503,
            detail={
                "error": "event_publishing_failed",
                "request_id": request_id,
            },
        ) from exc


async def publish_completed_event(
    request_id: str,
    data: dict,
) -> None:
    try:
        await publish_event(
            event_type="request.completed",
            request_id=request_id,
            data=data,
        )
    except Exception as exc:
        logger.exception(
            "Failed to publish request.completed",
            extra={"request_id": request_id},
        )

        raise HTTPException(
            status_code=503,
            detail={
                "error": "event_publishing_failed",
                "request_id": request_id,
                "result_may_have_been_processed": True,
            },
        ) from exc


async def _process_request(
    request: Request,
    response: Response,
    payload: dict = Body(...),
):
    request_id = str(uuid4())
    provider_router = request.app.state.provider_router

    request_started = time.perf_counter()

    attempted_providers = []
    attempts = []
    last_error = None

    # Persist the incoming request event before calling providers.
    await publish_received_event(request_id, payload)

    for attempt_number in range(1, settings.MAX_PROVIDER_ATTEMPTS + 1):
        try:
            lease = await select_provider_with_wait(
                provider_router=provider_router,
                exclude=set(attempted_providers),
                timeout=2.0,
            )

        except NoProviderAvailableError:
            break

        provider_name = lease.client.name
        attempted_providers.append(provider_name)

        started_at = time.perf_counter()

        async with lease:
            try:
                result = await lease.client.process(
                    payload=payload,
                    request_id=request_id,
                )

                latency_ms = (
                    time.perf_counter() - started_at
                ) * 1000

                await lease.success(latency_ms)

                attempts.append({
                    "provider": provider_name,
                    "attempt_number": attempt_number,
                    "status": "success",
                    "status_code": 200,
                    "latency_ms": latency_ms,
                    "error_message": None,
                })

                total_latency_ms = (
                    time.perf_counter() - request_started
                ) * 1000

                await publish_completed_event(
                    request_id,
                    {
                        "provider": provider_name,
                        "response_payload": result,
                        "success": True,
                        "status_code": 200,
                        "total_latency_ms": total_latency_ms,
                        "attempts": attempts,
                    },
                )

                response.headers["X-Request-ID"] = request_id

                logger.info(
                    "Request processed successfully",
                    extra={
                        "request_id": request_id,
                        "provider": provider_name,
                        "latency_ms": latency_ms,
                    },
                )

                return result

            except ProviderError as exc:
                latency_ms = (
                    time.perf_counter() - started_at
                ) * 1000

                await lease.failure()
                last_error = exc

                attempts.append({
                    "provider": provider_name,
                    "attempt_number": attempt_number,
                    "status": "failed",
                    "status_code": exc.status_code,
                    "latency_ms": latency_ms,
                    "error_message": exc.message,
                })

                logger.warning(
                    "Provider request failed",
                    extra={
                        "request_id": request_id,
                        "provider": provider_name,
                        "status_code": exc.status_code,
                        "error": exc.message,
                    },
                )

                # Non-retryable provider errors.
                if (
                    exc.status_code is not None
                    and exc.status_code < 500
                    and exc.status_code != 429
                ):
                    total_latency_ms = (
                        time.perf_counter() - request_started
                    ) * 1000

                    await publish_completed_event(
                        request_id,
                        {
                            "provider": provider_name,
                            "response_payload": {
                                "error": exc.message,
                            },
                            "success": False,
                            "status_code": 502,
                            "total_latency_ms": total_latency_ms,
                            "attempts": attempts,
                        },
                    )

                    raise HTTPException(
                        status_code=502,
                        detail="Provider rejected the request",
                    )

    total_latency_ms = (
        time.perf_counter() - request_started
    ) * 1000

    if last_error:
        failure_data = {
            "error": "all_provider_attempts_failed",
            "request_id": request_id,
            "attempted_providers": attempted_providers,
        }

        await publish_completed_event(
            request_id,
            {
                "provider": None,
                "response_payload": failure_data,
                "success": False,
                "status_code": 503,
                "total_latency_ms": total_latency_ms,
                "attempts": attempts,
            },
        )

        raise HTTPException(
            status_code=503,
            detail=failure_data,
        )

    failure_data = {
        "error": "no_provider_available",
        "request_id": request_id,
    }

    await publish_completed_event(
        request_id,
        {
            "provider": None,
            "response_payload": failure_data,
            "success": False,
            "status_code": 503,
            "total_latency_ms": total_latency_ms,
            "attempts": attempts,
        },
    )

    raise HTTPException(
        status_code=503,
        detail=failure_data,
    )


async def select_provider_with_wait(
    provider_router,
    exclude: set[str],
    timeout: float = 2.0,
    interval: float = 0.05,
):
    deadline = asyncio.get_running_loop().time() + timeout

    while True:
        try:
            return await provider_router.select(exclude=exclude)

        except NoProviderAvailableError:
            remaining = deadline - asyncio.get_running_loop().time()

            if remaining <= 0:
                raise

            await asyncio.sleep(min(interval, remaining))


@router.post("/v1/process")
async def process_request(
    request: Request,
    response: Response,
    payload: dict = Body(...),
):
    try:
        async with AdmissionController():
            return await _process_request(
                request=request,
                response=response,
                payload=payload,
            )

    except AdmissionLimitExceeded:
        raise HTTPException(
            status_code=503,
            detail={
                "error": "api_capacity_exceeded",
                "message": "Service is temporarily at capacity",
            },
            headers={"Retry-After": "1"},
        )
