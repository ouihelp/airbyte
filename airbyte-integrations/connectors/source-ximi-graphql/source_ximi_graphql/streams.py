from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping, MutableMapping, Optional
from zoneinfo import ZoneInfo

import requests
from airbyte_cdk.sources.streams import IncrementalMixin
from airbyte_cdk.sources.streams.http import HttpStream

from .auth import XimiJWTAuthenticator


PARIS_TZ = ZoneInfo("Europe/Paris")


def _parse_iso_datetime(value: str) -> datetime:
    """Parse an ISO 8601 datetime returned by Ximi GraphQL.

    Ximi returns naive datetimes expressed in Europe/Paris local time
    (handles CET/CEST DST transitions). Aware datetimes (with explicit
    offset) are preserved as-is.
    """
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=PARIS_TZ)
    return dt


def _normalize_iso_datetime(value: Optional[str]) -> Optional[str]:
    """Convert a Ximi datetime to RFC 3339 in UTC with `Z` suffix.

    Postgres destinations null fields whose value is not RFC 3339-compliant
    (no offset). We parse the value as Europe/Paris (Ximi's convention) and
    re-emit it in UTC.
    """
    if not value:
        return value
    return _parse_iso_datetime(value).astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _start_upper_bound(lookahead_months: int, now: Optional[datetime] = None) -> str:
    """First day of (current_month + lookahead_months), UTC, ISO 8601 with `Z`.

    Used as a strict upper bound on the intervention `start` field so we never
    ingest interventions scheduled too far into the future.
    """
    today = now or datetime.now(timezone.utc)
    month_index = today.month - 1 + lookahead_months
    year = today.year + month_index // 12
    month = month_index % 12 + 1
    return datetime(year, month, 1, tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")


class XimiGraphQLStream(HttpStream, ABC):
    """Base GraphQL stream for the Ximi API.

    All queries are POSTed to `{api_url}/api/graphql` and authenticated with a
    fresh RS512 JWT generated per request by `XimiJWTAuthenticator`.
    """

    http_method = "POST"
    primary_key = "entityId"

    def __init__(self, api_url: str, authenticator: XimiJWTAuthenticator, page_size: int = 200, **kwargs):
        super().__init__(authenticator=authenticator)
        self._api_url = api_url.rstrip("/")
        self._page_size = page_size

    @property
    def url_base(self) -> str:
        return f"{self._api_url}/"

    def path(self, **_: Any) -> str:
        return "api/graphql"

    @property
    @abstractmethod
    def query(self) -> str:
        """The GraphQL query document."""

    @property
    @abstractmethod
    def data_field(self) -> str:
        """Top-level field name under `data` that holds the connection (e.g. `interventions`)."""

    def request_params(self, **_: Any) -> MutableMapping[str, Any]:
        return {}

    def request_headers(self, **_: Any) -> Mapping[str, Any]:
        return {"Content-Type": "application/json"}

    @abstractmethod
    def _graphql_variables(
        self,
        stream_state: Mapping[str, Any],
        stream_slice: Optional[Mapping[str, Any]],
        next_page_token: Optional[Mapping[str, Any]],
    ) -> Mapping[str, Any]:
        """Build the `variables` block for the GraphQL query."""

    def request_body_json(
        self,
        stream_state: Mapping[str, Any],
        stream_slice: Mapping[str, Any] = None,
        next_page_token: Mapping[str, Any] = None,
    ) -> Optional[Mapping[str, Any]]:
        return {
            "query": self.query,
            "variables": self._graphql_variables(stream_state, stream_slice, next_page_token),
        }

    def _connection(self, response: requests.Response) -> Mapping[str, Any]:
        payload = response.json()
        if payload.get("errors"):
            raise RuntimeError(f"GraphQL errors: {payload['errors']}")
        data = payload.get("data") or {}
        return data.get(self.data_field) or {}

    def next_page_token(self, response: requests.Response) -> Optional[Mapping[str, Any]]:
        page_info = self._connection(response).get("pageInfo") or {}
        if page_info.get("hasNextPage"):
            return {"after": page_info.get("endCursor")}
        return None

    def parse_response(self, response: requests.Response, **_: Any) -> Iterable[Mapping[str, Any]]:
        yield from (self._connection(response).get("items") or [])


INTERVACATIONS_QUERY = """
query Intervacations(
    $first: Int!
    $after: String
    $filter: InterventionFilters
) {
    interventions(
        first: $first
        after: $after
        filterBy: $filter
        sortBy: MTIME_ASC
    ) {
        items {
            entityId
            mTime
            start
            paidTravelTime
            paidInactivityTime
            paidTravelDistance
        }
        pageInfo { hasNextPage endCursor }
        totalCount
    }
}
"""


class Intervacations(XimiGraphQLStream, IncrementalMixin):
    """Ximi interventions, restricted to the intervacation-related fields.

    Incremental on `mTime`: each page is fetched in `MTIME_ASC` order filtered by
    `mTime >= cursor`, and the cursor is advanced to the max `mTime` seen.
    """

    cursor_field = "mTime"
    data_field = "interventions"

    def __init__(
        self,
        api_url: str,
        authenticator: XimiJWTAuthenticator,
        start_date: Optional[str],
        start_lookahead_months: int = 3,
        page_size: int = 200,
    ):
        super().__init__(api_url=api_url, authenticator=authenticator, page_size=page_size)
        self._start_date = start_date
        self._cursor_value: Optional[str] = None
        self._max_start = _start_upper_bound(start_lookahead_months)

    @property
    def query(self) -> str:
        return INTERVACATIONS_QUERY

    @property
    def state(self) -> Mapping[str, Any]:
        if self._cursor_value is not None:
            return {self.cursor_field: self._cursor_value}
        return {}

    @state.setter
    def state(self, value: Mapping[str, Any]) -> None:
        if value and value.get(self.cursor_field):
            self._cursor_value = value[self.cursor_field]

    def _graphql_variables(
        self,
        stream_state: Mapping[str, Any],
        stream_slice: Optional[Mapping[str, Any]],
        next_page_token: Optional[Mapping[str, Any]],
    ) -> Mapping[str, Any]:
        filter_payload: dict[str, Any] = {}
        previous_run_cursor = (stream_state or {}).get(self.cursor_field)
        if previous_run_cursor:
            filter_payload[self.cursor_field] = {"greaterthan": previous_run_cursor}
        start_filter: dict[str, Any] = {"lessthan": self._max_start}
        if self._start_date:
            start_filter["greaterorequal"] = self._start_date
        filter_payload["start"] = start_filter
        return {
            "first": self._page_size,
            "after": next_page_token["after"] if next_page_token else None,
            "filter": filter_payload,
        }

    def read_records(self, *args: Any, **kwargs: Any) -> Iterable[Mapping[str, Any]]:
        for record in super().read_records(*args, **kwargs):
            m_time = record.get(self.cursor_field)
            if m_time:
                if self._cursor_value is None or _parse_iso_datetime(m_time) > _parse_iso_datetime(self._cursor_value):
                    self._cursor_value = m_time
                record[self.cursor_field] = _normalize_iso_datetime(m_time)
            if record.get("start"):
                record["start"] = _normalize_iso_datetime(record["start"])
            yield record
