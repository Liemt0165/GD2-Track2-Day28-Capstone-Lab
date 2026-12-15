"""HS256 token contract used by agent-api and the MCP services."""

import os
from datetime import datetime, timezone

import jwt

from shared.permissions import ROLES

ISSUER = "vin-day28"


def _secret():
    secret = os.environ.get("JWT_SECRET")
    if not secret:
        raise RuntimeError("JWT_SECRET is required")
    return secret


def issue(sub: str, role: str, ttl: int = 3600) -> str:
    if not isinstance(sub, str) or not sub.strip() or role not in ROLES or ttl <= 0:
        raise ValueError("Invalid subject, role or token lifetime")
    now = int(datetime.now(timezone.utc).timestamp())
    return jwt.encode(
        {"iss": ISSUER, "sub": sub, "role": role, "iat": now, "exp": now + ttl},
        _secret(),
        algorithm="HS256",
    )


def verify(token: str) -> dict:
    claims = jwt.decode(
        token,
        _secret(),
        algorithms=["HS256"],
        issuer=ISSUER,
        options={"require": ["iss", "exp", "sub", "role"]},
    )
    if not claims["sub"].strip():
        raise jwt.InvalidTokenError("Invalid subject")
    if not isinstance(claims["role"], str) or claims["role"] not in ROLES:
        raise jwt.InvalidTokenError("Invalid role")
    return claims


def verify_bearer(value: str) -> dict:
    parts = value.split()
    if len(parts) != 2 or parts[0].lower() != "bearer":
        raise jwt.InvalidTokenError("Missing bearer token")
    return verify(parts[1])
