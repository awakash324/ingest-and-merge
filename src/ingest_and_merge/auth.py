import hmac
import json
import os
from collections.abc import Mapping
from typing import Any

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer


MIN_API_KEY_LENGTH = 32
_bearer_auth = HTTPBearer(auto_error=False)


def validate_api_key(value: Any) -> str:
    if (
        not isinstance(value, str)
        or len(value) < MIN_API_KEY_LENGTH
        or not value.isascii()
        or any(character.isspace() for character in value)
    ):
        raise ValueError("API keys must be at least 32 non-whitespace ASCII characters")
    return value


def validate_tenant_api_keys(keys: Mapping[str, str]) -> dict[str, str]:
    validated: dict[str, str] = {}
    for tenant_id, api_key in keys.items():
        if not isinstance(tenant_id, str) or not tenant_id or tenant_id.strip() != tenant_id:
            raise ValueError("tenant API key mapping has an invalid tenant ID")
        validated[tenant_id] = validate_api_key(api_key)
    if len(set(validated.values())) != len(validated):
        raise ValueError("tenant API keys must be unique")
    return validated


def tenant_api_keys_from_environment() -> dict[str, str]:
    raw_keys = os.getenv("TENANT_API_KEYS")
    if not raw_keys:
        return {}
    try:
        keys = json.loads(raw_keys)
    except json.JSONDecodeError:
        raise ValueError("TENANT_API_KEYS must be a JSON object") from None
    if not isinstance(keys, dict):
        raise ValueError("TENANT_API_KEYS must be a JSON object")
    return validate_tenant_api_keys(keys)


def api_key_from_environment(name: str) -> str | None:
    value = os.getenv(name)
    return validate_api_key(value) if value else None


def _unauthorized() -> HTTPException:
    return HTTPException(
        status_code=401,
        detail="invalid or missing API key",
        headers={"WWW-Authenticate": "Bearer"},
    )


def _check_api_key(
    expected: str | None,
    credentials: HTTPAuthorizationCredentials | None,
    *,
    configured: bool,
) -> None:
    if not configured:
        raise HTTPException(
            status_code=503,
            detail="API key authentication is not configured",
        )
    if (
        expected is None
        or credentials is None
        or credentials.scheme.casefold() != "bearer"
        or not credentials.credentials.isascii()
        or not hmac.compare_digest(credentials.credentials, expected)
    ):
        raise _unauthorized()


def require_tenant_api_key(
    tenant_id: str,
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer_auth),
) -> None:
    tenant_api_keys: dict[str, str] = request.app.state.tenant_api_keys
    _check_api_key(
        tenant_api_keys.get(tenant_id),
        credentials,
        configured=bool(tenant_api_keys),
    )


def require_admin_api_key(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer_auth),
) -> None:
    admin_api_key: str | None = request.app.state.admin_api_key
    _check_api_key(admin_api_key, credentials, configured=admin_api_key is not None)
