from fastapi import FastAPI

from ingest_and_merge.routers import (
    admin_router,
    health_router,
    members_router,
    metrics_router,
    outcomes_router,
    worklists_router,
)
from ingest_and_merge.store import MemberStore


def create_app(store: MemberStore | None = None) -> FastAPI:
    app = FastAPI(
        title="Member Export Service",
        description="Tenant-scoped service for consent-aware member export data.",
        version="0.2.0",
    )
    app.state.member_store = store

    for router in (
        health_router,
        members_router,
        metrics_router,
        worklists_router,
        outcomes_router,
        admin_router,
    ):
        app.include_router(router)

    return app


app = create_app()
