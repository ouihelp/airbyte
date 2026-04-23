from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping, MutableMapping, Optional

import requests
from airbyte_cdk.sources.streams import IncrementalMixin
from airbyte_cdk.sources.streams.http import HttpStream

from .auth import XimiJWTAuthenticator


def _parse_iso_datetime(value: str) -> datetime:
    """Parse an ISO 8601 datetime as returned by Ximi GraphQL."""
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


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

    def __init__(self, api_url: str, authenticator: XimiJWTAuthenticator, start_date: Optional[str], page_size: int = 200):
        super().__init__(api_url=api_url, authenticator=authenticator, page_size=page_size)
        self._start_date = start_date
        self._cursor_value: Optional[str] = None

    @property
    def query(self) -> str:
        return INTERVACATIONS_QUERY

    @property
    def state(self) -> Mapping[str, Any]:
        if self._cursor_value is not None:
            return {self.cursor_field: self._cursor_value}
        if self._start_date:
            return {self.cursor_field: self._start_date}
        return {}

    @state.setter
    def state(self, value: Mapping[str, Any]) -> None:
        if value and value.get(self.cursor_field):
            self._cursor_value = value[self.cursor_field]

    def _watermark(self, stream_state: Mapping[str, Any]) -> Optional[str]:
        return (
            (stream_state or {}).get(self.cursor_field)
            or self._cursor_value
            or self._start_date
        )

    def _graphql_variables(
        self,
        stream_state: Mapping[str, Any],
        stream_slice: Optional[Mapping[str, Any]],
        next_page_token: Optional[Mapping[str, Any]],
    ) -> Mapping[str, Any]:
        watermark = self._watermark(stream_state)
        filter_payload: dict[str, Any] = {}
        if watermark:
            filter_payload["mTime"] = {"greaterorequal": watermark}
        return {
            "first": self._page_size,
            "after": next_page_token["after"] if next_page_token else None,
            "filter": filter_payload or None,
        }

    def read_records(self, *args: Any, **kwargs: Any) -> Iterable[Mapping[str, Any]]:
        for record in super().read_records(*args, **kwargs):
            m_time = record.get(self.cursor_field)
            if m_time:
                if self._cursor_value is None or _parse_iso_datetime(m_time) > _parse_iso_datetime(self._cursor_value):
                    self._cursor_value = m_time
            yield record
