from datetime import datetime, timedelta, timezone
from typing import Any, Mapping

import jwt
import requests
from requests.auth import AuthBase

JWT_ALGORITHM = "RS512"
JWT_TTL_SECONDS = 10 * 60
HEADER_NAME = "api-key"


class XimiJWTAuthenticator(AuthBase):
    """Signs each request with a fresh short-lived RS512 JWT.

    The Ximi GraphQL API expects the token in the `api-key` header and encodes
    `sub` (user_id) and `partition` (tenant partition) claims.
    """

    def __init__(self, user_id: str, rsa_private_key: str, partition_id: int) -> None:
        self._user_id = user_id
        self._rsa_private_key = rsa_private_key
        self._partition_id = partition_id

    def _make_token(self) -> str:
        exp = (datetime.now(timezone.utc) + timedelta(seconds=JWT_TTL_SECONDS)).timestamp()
        return jwt.encode(
            payload={
                "sub": self._user_id,
                "exp": exp,
                "partition": self._partition_id,
            },
            algorithm=JWT_ALGORITHM,
            key=self._rsa_private_key,
        )

    def get_auth_header(self) -> Mapping[str, Any]:
        return {HEADER_NAME: self._make_token()}

    def __call__(self, request: requests.PreparedRequest) -> requests.PreparedRequest:
        request.headers[HEADER_NAME] = self._make_token()
        return request
