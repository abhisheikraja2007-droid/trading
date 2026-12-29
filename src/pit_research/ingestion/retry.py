import random
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import httpx
from pydantic import BaseModel, Field

from pit_research.ingestion.base import TokenBucketRateLimiter

DEFAULT_RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})


class RetryConfig(BaseModel):
    max_attempts: int = Field(default=4, ge=1, le=10)
    base_delay_seconds: float = Field(default=0.5, gt=0.0)
    max_delay_seconds: float = Field(default=30.0, gt=0.0)
    jitter_ratio: float = Field(default=0.25, ge=0.0, le=1.0)
    retryable_status_codes: frozenset[int] = Field(default=DEFAULT_RETRYABLE_STATUS_CODES)


class RateLimitConfig(BaseModel):
    requests_per_second: float = Field(default=5.0, gt=0.0)
    burst_capacity: int = Field(default=1, ge=1)


class RetryOutcome(BaseModel):
    attempts: int
    retries_attempted: int
    total_sleep_seconds: float


class RetryableHttpError(Exception):
    def __init__(
        self,
        status_code: int,
        message: str,
        retry_after_seconds: float | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retry_after_seconds = retry_after_seconds


class ConfigurableRateLimiter:
    def __init__(
        self,
        requests_per_second: float = 5.0,
        burst_capacity: int = 1,
    ) -> None:
        if requests_per_second <= 0:
            raise ValueError("requests_per_second must be positive")
        if burst_capacity < 1:
            raise ValueError("burst_capacity must be >= 1")
        self._rate = requests_per_second
        self._capacity = float(burst_capacity)
        self._tokens = float(burst_capacity)
        self._lock = threading.Lock()
        self._last_refill = time.monotonic()

    @property
    def requests_per_second(self) -> float:
        return self._rate

    def reconfigure(self, requests_per_second: float, burst_capacity: int | None = None) -> None:
        if requests_per_second <= 0:
            raise ValueError("requests_per_second must be positive")
        with self._lock:
            self._rate = requests_per_second
            if burst_capacity is not None:
                if burst_capacity < 1:
                    raise ValueError("burst_capacity must be >= 1")
                self._capacity = float(burst_capacity)
                self._tokens = min(self._tokens, self._capacity)

    def acquire(self) -> None:
        while True:
            with self._lock:
                now = time.monotonic()
                elapsed = max(0.0, now - self._last_refill)
                self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)
                self._last_refill = now
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return
                wait_seconds = (1.0 - self._tokens) / self._rate
            time.sleep(wait_seconds)


def parse_retry_after(header_value: str | None) -> float | None:
    if not header_value:
        return None
    cleaned = header_value.strip()
    if not cleaned:
        return None
    try:
        seconds = float(cleaned)
        return max(0.0, seconds)
    except ValueError:
        pass
    try:
        target_dt = parsedate_to_datetime(cleaned)
        if target_dt.tzinfo is None:
            target_dt = target_dt.replace(tzinfo=UTC)
        delta = (target_dt.astimezone(UTC) - datetime.now(UTC)).total_seconds()
        return max(0.0, delta)
    except (TypeError, ValueError):
        return None


def compute_backoff_delay(
    attempt: int,
    config: RetryConfig,
    retry_after_seconds: float | None = None,
) -> float:
    exp_delay = min(config.max_delay_seconds, config.base_delay_seconds * (2.0 ** max(0, attempt - 1)))
    jitter = random.uniform(0.0, exp_delay * config.jitter_ratio)
    delay = min(config.max_delay_seconds, exp_delay + jitter)
    if retry_after_seconds is not None:
        delay = min(config.max_delay_seconds, max(delay, retry_after_seconds))
    return delay


def _extract_retry_after(exc: Exception) -> float | None:
    if isinstance(exc, RetryableHttpError):
        return exc.retry_after_seconds
    if isinstance(exc, httpx.HTTPStatusError):
        return parse_retry_after(exc.response.headers.get("Retry-After"))
    return None


def _is_retryable_exception(exc: Exception, config: RetryConfig) -> bool:
    if isinstance(exc, RetryableHttpError):
        return exc.status_code in config.retryable_status_codes
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code in config.retryable_status_codes
    return isinstance(exc, (httpx.TimeoutException, httpx.TransportError, TimeoutError, ConnectionError))


def execute_with_retry[T](
    fn: Callable[[], T],
    config: RetryConfig | None = None,
    rate_limiter: ConfigurableRateLimiter | TokenBucketRateLimiter | None = None,
    on_retry: Callable[[int, Exception, float], None] | None = None,
) -> tuple[T, RetryOutcome]:
    cfg = config or RetryConfig()
    total_sleep = 0.0
    for attempt in range(1, cfg.max_attempts + 1):
        if rate_limiter is not None:
            rate_limiter.acquire()
        try:
            result = fn()
            return result, RetryOutcome(
                attempts=attempt,
                retries_attempted=attempt - 1,
                total_sleep_seconds=total_sleep,
            )
        except Exception as exc:
            if attempt >= cfg.max_attempts or not _is_retryable_exception(exc, cfg):
                raise
            delay = compute_backoff_delay(attempt, cfg, _extract_retry_after(exc))
            if on_retry is not None:
                on_retry(attempt, exc, delay)
            if delay > 0.0:
                time.sleep(delay)
                total_sleep += delay
    raise RuntimeError("execute_with_retry exhausted attempts unexpectedly")


def request_with_retry(
    client: httpx.Client,
    method: str,
    url: str,
    *,
    retry_config: RetryConfig | None = None,
    rate_limiter: ConfigurableRateLimiter | TokenBucketRateLimiter | None = None,
    on_retry: Callable[[int, Exception, float], None] | None = None,
    **kwargs: Any,
) -> tuple[httpx.Response, RetryOutcome]:
    cfg = retry_config or RetryConfig()

    def _call() -> httpx.Response:
        resp = client.request(method, url, **kwargs)
        if resp.status_code in cfg.retryable_status_codes:
            retry_after = parse_retry_after(resp.headers.get("Retry-After"))
            raise RetryableHttpError(
                status_code=resp.status_code,
                message=f"HTTP {resp.status_code} from {url}",
                retry_after_seconds=retry_after,
            )
        return resp

    return execute_with_retry(
        _call,
        config=cfg,
        rate_limiter=rate_limiter,
        on_retry=on_retry,
    )
