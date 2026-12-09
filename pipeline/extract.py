"""REST API extraction with structured error handling and exponential-backoff retries."""

import logging
import time
from typing import Any

import requests

logger = logging.getLogger(__name__)

RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


class ExtractionError(RuntimeError):
    """Raised when the REST API fails after exhausting all retry attempts."""


def fetch_records(
    api_url: str,
    *,
    timeout: float = 10.0,
    max_retries: int = 3,
    backoff_factor: float = 1.0,
    session: requests.Session | None = None,
) -> list[dict[str, Any]]:
    """Fetch JSON records from a REST API with retries on transient failures."""
    client = session or requests.Session()
    last_error: Exception | None = None

    for attempt in range(1, max_retries + 1):
        try:
            response = client.get(api_url, timeout=timeout)
            if response.status_code in RETRYABLE_STATUS_CODES:
                raise requests.HTTPError(
                    f"Retryable HTTP {response.status_code}", response=response
                )
            response.raise_for_status()
            payload = response.json()
            return _unwrap_records(payload)
        except (requests.Timeout, requests.ConnectionError, requests.HTTPError, ValueError) as exc:
            # Do not retry non-retryable 4xx client errors (e.g. 400, 401, 404).
            if (
                isinstance(exc, requests.HTTPError)
                and exc.response is not None
                and exc.response.status_code not in RETRYABLE_STATUS_CODES
            ):
                raise ExtractionError(
                    f"Non-retryable HTTP {exc.response.status_code} from {api_url}"
                ) from exc

            last_error = exc
            if attempt < max_retries:
                sleep_seconds = backoff_factor * (2 ** (attempt - 1))
                logger.warning(
                    "Extract attempt %d/%d failed (%s). Retrying in %.1fs...",
                    attempt,
                    max_retries,
                    exc,
                    sleep_seconds,
                )
                time.sleep(sleep_seconds)

    raise ExtractionError(
        f"Failed to fetch data from {api_url} after {max_retries} attempts"
    ) from last_error


def _unwrap_records(payload: Any) -> list[dict[str, Any]]:
    """Normalize common REST API JSON shapes into a list of raw record dicts."""
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if isinstance(payload, dict):
        for key in ("hits", "results", "items", "data"):
            if isinstance(payload.get(key), list):
                return [item for item in payload[key] if isinstance(item, dict)]
        return [payload]
    raise ValueError(f"Unsupported API payload type: {type(payload).__name__}")
