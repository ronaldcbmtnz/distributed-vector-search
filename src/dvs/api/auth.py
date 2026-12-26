"""Authentication (API key → client) and per-collection authorization, enforced server-side.

Keys are configured as sha256 digests; the clear key is only hashed, never stored or logged.
Isolation between clients never relies on a filter sent by the client (decision D16).
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Literal

from starlette.datastructures import Headers
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from dvs.api.errors import error_body, status_for
from dvs.config import Config
from dvs.core.errors import PermissionDenied, Unauthenticated

Action = Literal["read", "write"]


@dataclass(frozen=True, slots=True)
class Principal:
    client: str
    read: frozenset[str]
    write: frozenset[str]
    admin: bool


class Authenticator:
    def __init__(self, config: Config) -> None:
        self._by_digest = {
            digest: Principal(p.client, frozenset(p.read), frozenset(p.write), p.admin)
            for digest, p in config.api_keys.items()
        }

    def authenticate(self, authorization: str | None) -> Principal:
        if not authorization or not authorization.startswith("Bearer "):
            raise Unauthenticated("missing bearer API key")
        digest = hashlib.sha256(authorization[len("Bearer ") :].strip().encode()).hexdigest()
        principal = self._by_digest.get(digest)
        if principal is None:
            raise Unauthenticated("invalid API key")
        return principal

    @staticmethod
    def authorize(p: Principal, collection: str, action: Action) -> None:
        allowed = p.read if action == "read" else p.write
        if collection not in allowed:
            raise PermissionDenied(f"no {action} permission on collection", collection=collection)

    @staticmethod
    def require_admin(p: Principal) -> None:
        if not p.admin:
            raise PermissionDenied("admin permission required")


class KeyBeforeBody:
    """ASGI middleware: a request without a valid key is refused before its body is read.

    FastAPI reads and parses the body before it calls the handler that checks the key, and the
    parsing runs on the event loop: 40 MB from anybody, without a key, kept a gateway from
    answering everyone else for 6 s. The handlers still check the key, to know whose it is.
    """

    def __init__(self, app: ASGIApp, auth: Authenticator, public: Iterable[str | None]) -> None:
        self.app = app
        self.auth = auth
        self.public = frozenset(public)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and scope["path"] not in self.public:
            try:
                self.auth.authenticate(Headers(scope=scope).get("authorization"))
            except Unauthenticated as e:
                refusal = JSONResponse(error_body(e), status_code=status_for(e))
                await refusal(scope, receive, send)
                return
        await self.app(scope, receive, send)
