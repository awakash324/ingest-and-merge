import json
import math
import time
from collections.abc import Callable, Iterator
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlencode, urljoin, urlsplit, urlunsplit
from urllib.request import Request, urlopen
from typing import Any

from ingest_and_merge.normalization import PAGE_FIELDS


class SourceApiError(RuntimeError):
    def __init__(
        self,
        message: str,
        *,
        retryable: bool = False,
        retry_after: float | None = None,
    ):
        super().__init__(message)
        self.retryable = retryable
        self.retry_after = retry_after


Transport = Callable[[str, dict[str, str], float], bytes]


class RequestRateLimiter:
    def __init__(
        self,
        interval: float = 1 / 3,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ):
        if interval < 0:
            raise ValueError("request interval must not be negative")
        self.interval = interval
        self.clock = clock
        self.sleeper = sleeper
        self._last_request_at: float | None = None

    def wait(self) -> None:
        now = self.clock()
        if self._last_request_at is not None:
            wait = self.interval - (now - self._last_request_at)
            if wait > 0:
                self.sleeper(wait)
                now = self.clock()
        self._last_request_at = now


def _url_transport(url: str, headers: dict[str, str], timeout: float) -> bytes:
    request = Request(url, headers=headers, method="GET")
    try:
        with urlopen(request, timeout=timeout) as response:
            return response.read()
    except HTTPError as error:
        retryable = error.code == 429 or 500 <= error.code < 600
        retry_after = _parse_retry_after(error.headers.get("Retry-After")) if error.headers else None
        raise SourceApiError(
            f"source returned HTTP {error.code}",
            retryable=retryable,
            retry_after=retry_after,
        ) from None
    except (URLError, TimeoutError, OSError):
        raise SourceApiError("source request failed", retryable=True) from None


class MemberApiClient:
    def __init__(
        self,
        base_url: str,
        endpoint_path: str,
        *,
        token: str | None = None,
        timeout: float = 10.0,
        max_attempts: int = 3,
        min_request_interval: float = 1 / 3,
        transport: Transport | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
        rate_limiter: RequestRateLimiter | None = None,
    ):
        base = urlsplit(base_url)
        if (
            base.scheme not in {"http", "https"}
            or not base.netloc
            or base.username is not None
            or base.password is not None
            or base.query
            or base.fragment
        ):
            raise ValueError("source base URL must be an HTTP(S) URL without query or fragment")
        endpoint = urlsplit(endpoint_path)
        if not endpoint.path.startswith("/") or endpoint.query or endpoint.fragment:
            raise ValueError("source endpoint path must be an absolute path without query or fragment")
        if timeout <= 0 or max_attempts < 1 or min_request_interval < 0:
            raise ValueError("timeout, retry count, and request interval must be valid")

        self.base_url = urlunsplit((base.scheme, base.netloc, base.path.rstrip("/"), "", ""))
        self.endpoint_path = endpoint.path
        self.endpoint_url = f"{self.base_url}{self.endpoint_path}"
        self.token = token
        self.timeout = timeout
        self.max_attempts = max_attempts
        self.transport = transport or _url_transport
        self.sleeper = sleeper
        self.rate_limiter = rate_limiter or RequestRateLimiter(
            min_request_interval, clock=clock, sleeper=sleeper
        )

    def fetch_page(self, page: int) -> dict[str, Any]:
        return self.fetch_document(query={"page": page})

    def fetch_document(self, *, query: dict[str, Any] | None = None) -> dict[str, Any]:
        query_string = f"?{urlencode(query)}" if query else ""
        url = f"{self.endpoint_url}{query_string}"
        headers = {"Accept": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        for attempt in range(self.max_attempts):
            try:
                self.rate_limiter.wait()
                body = self.transport(url, headers, self.timeout)
                try:
                    document = json.loads(body)
                except (UnicodeDecodeError, json.JSONDecodeError):
                    raise SourceApiError("source returned invalid JSON") from None
                if not isinstance(document, dict):
                    raise SourceApiError("source returned an invalid page")
                return document
            except SourceApiError as error:
                if not error.retryable or attempt + 1 == self.max_attempts:
                    raise
                delay = error.retry_after
                if delay is None:
                    delay = min(0.1 * (2**attempt), 1.0)
                self.sleeper(max(delay, 0))
        raise SourceApiError("source request failed")

    def pages(self) -> Iterator[dict[str, Any]]:
        requested_page = 1
        visited: set[int] = set()
        expected_snapshot_date: str | None = None
        expected_total_pages: int | None = None

        while True:
            if requested_page in visited:
                raise SourceApiError("source pagination loop detected")
            document = self.fetch_page(requested_page)
            metadata = _validate_metadata(
                document,
                requested_page,
                expected_snapshot_date=expected_snapshot_date,
                expected_total_pages=expected_total_pages,
            )
            expected_snapshot_date = metadata["snapshot_date"]
            expected_total_pages = metadata["total_pages"]
            visited.add(requested_page)
            yield document

            next_page = metadata["next_page"]
            if next_page is None:
                if visited != set(range(1, expected_total_pages + 1)):
                    raise SourceApiError("source pagination ended before all pages were fetched")
                return
            if isinstance(next_page, str):
                requested_page = self._page_number_from_link(
                    next_page, requested_page, expected_total_pages
                )
            else:
                requested_page = next_page

    def _page_number_from_link(
        self, next_page: str, current_page: int, total_pages: int
    ) -> int:
        candidate = urlsplit(urljoin(self.endpoint_url, next_page))
        endpoint = urlsplit(self.endpoint_url)
        if (
            candidate.scheme != endpoint.scheme
            or candidate.netloc != endpoint.netloc
            or candidate.path != endpoint.path
            or candidate.fragment
        ):
            raise SourceApiError("source next-page link is invalid")
        query = parse_qs(candidate.query, keep_blank_values=True)
        page_values = query.get("page", [])
        if set(query) != {"page"} or len(page_values) != 1:
            raise SourceApiError("source next-page link is invalid")
        page_value = page_values[0]
        if not page_value.isascii() or not page_value.isdecimal():
            raise SourceApiError("source next-page link is invalid")
        page = int(page_value)
        if page <= current_page or page > total_pages:
            raise SourceApiError("source next-page link is invalid")
        return page


def _validate_metadata(
    document: dict[str, Any],
    requested_page: int,
    *,
    expected_snapshot_date: str | None,
    expected_total_pages: int | None,
) -> dict[str, Any]:
    if set(document) != PAGE_FIELDS:
        raise SourceApiError("source page has an invalid shape")

    snapshot_date = document["snapshot_date"]
    page = document["page"]
    page_size = document["page_size"]
    total_pages = document["total_pages"]
    next_page = document["next_page"]
    data = document["data"]
    if (
        not isinstance(snapshot_date, str)
        or isinstance(page, bool)
        or not isinstance(page, int)
        or page != requested_page
        or isinstance(page_size, bool)
        or not isinstance(page_size, int)
        or page_size < 0
        or isinstance(total_pages, bool)
        or not isinstance(total_pages, int)
        or total_pages < 1
        or page > total_pages
        or not isinstance(data, list)
        or len(data) > page_size
        or (
            next_page is not None
            and (
                isinstance(next_page, bool)
                or (
                    isinstance(next_page, int)
                    and (next_page <= page or next_page > total_pages)
                )
                or (
                    isinstance(next_page, str)
                    and not next_page.strip()
                )
                or not isinstance(next_page, (int, str))
            )
        )
        or (next_page is None and page != total_pages)
        or (expected_snapshot_date is not None and snapshot_date != expected_snapshot_date)
        or (expected_total_pages is not None and total_pages != expected_total_pages)
    ):
        raise SourceApiError("source page metadata is inconsistent")

    try:
        normalized_snapshot_date = date.fromisoformat(snapshot_date).isoformat()
    except ValueError:
        raise SourceApiError("source snapshot date is invalid") from None
    if normalized_snapshot_date != snapshot_date:
        raise SourceApiError("source snapshot date is invalid")

    return {
        "snapshot_date": snapshot_date,
        "total_pages": total_pages,
        "next_page": next_page,
    }


class RecentClaimsClient(MemberApiClient):
    def fetch_claims_document(self) -> dict[str, Any]:
        document = self.fetch_document()
        if not isinstance(document.get("data"), list):
            raise SourceApiError("claims response has an invalid shape")
        return document


def _parse_retry_after(value: str | None) -> float | None:
    if not value:
        return None
    try:
        seconds = float(value)
        return max(seconds, 0.0) if math.isfinite(seconds) else None
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(value)
            if retry_at.tzinfo is None:
                retry_at = retry_at.replace(tzinfo=timezone.utc)
            return max((retry_at - datetime.now(timezone.utc)).total_seconds(), 0.0)
        except (TypeError, ValueError, OverflowError):
            return None
