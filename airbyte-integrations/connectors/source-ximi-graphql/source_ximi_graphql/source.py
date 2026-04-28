from typing import Any, List, Mapping, Tuple

import requests
from airbyte_cdk.sources import AbstractSource
from airbyte_cdk.sources.streams import Stream

from .auth import XimiJWTAuthenticator
from .streams import Intervacations

PING_QUERY = "query Ping { __typename }"


class SourceXimiGraphql(AbstractSource):
    @staticmethod
    def _build_authenticator(config: Mapping[str, Any]) -> XimiJWTAuthenticator:
        return XimiJWTAuthenticator(
            user_id=str(config["user_id"]),
            rsa_private_key=config["rsa_private_key"],
            partition_id=int(config.get("partition_id", 2)),
        )

    def check_connection(self, logger, config: Mapping[str, Any]) -> Tuple[bool, Any]:
        try:
            authenticator = self._build_authenticator(config)
            url = f"{config['api_url'].rstrip('/')}/api/graphql"
            response = requests.post(
                url,
                json={"query": PING_QUERY},
                headers={"Content-Type": "application/json", **authenticator.get_auth_header()},
                timeout=30,
            )
            response.raise_for_status()
            payload = response.json()
            if payload.get("errors"):
                return False, f"GraphQL errors: {payload['errors']}"
            return True, None
        except Exception as exc:
            return False, repr(exc)

    def streams(self, config: Mapping[str, Any]) -> List[Stream]:
        authenticator = self._build_authenticator(config)
        return [
            Intervacations(
                api_url=config["api_url"],
                authenticator=authenticator,
                start_date=config.get("start_date"),
                start_lookahead_months=int(config.get("start_lookahead_months", 3)),
                page_size=int(config.get("page_size", 200)),
            ),
        ]
