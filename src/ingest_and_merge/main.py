from collections.abc import Mapping

from fastapi import FastAPI

from ingest_and_merge.auth import (
    api_key_from_environment,
    tenant_api_keys_from_environment,
    validate_api_key,
    validate_tenant_api_keys,
)
from ingest_and_merge.routers import (
    admin_router,
    exports_router,
    health_router,
    members_router,
    metrics_router,
    outcomes_router,
    worklists_router,
)
from ingest_and_merge.store import MemberStore


def create_app(
    store: MemberStore | None = None,
    *,
    tenant_api_keys: Mapping[str, str] | None = None,
    admin_api_key: str | None = None,
) -> FastAPI:
    app = FastAPI(
        title="Member Export Service",
        description="Tenant-scoped service for consent-aware member export data.",
        version="0.2.0",
    )
    app.state.member_store = store
    app.state.tenant_api_keys = (
        tenant_api_keys_from_environment()
        if tenant_api_keys is None
        else validate_tenant_api_keys(tenant_api_keys)
    )
    app.state.admin_api_key = (
        api_key_from_environment("ADMIN_API_KEY")
        if admin_api_key is None
        else validate_api_key(admin_api_key)
    )
    if app.state.admin_api_key in app.state.tenant_api_keys.values():
        raise ValueError("ADMIN_API_KEY must be distinct from tenant API keys")

    for router in (
        health_router,
        exports_router,
        members_router,
        metrics_router,
        worklists_router,
        outcomes_router,
        admin_router,
    ):
        app.include_router(router)

    return app


app = create_app()
