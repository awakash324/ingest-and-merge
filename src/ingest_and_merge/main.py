from datetime import datetime
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from ingest_and_merge.store import MemberStore


class RecentClaim(BaseModel):
    code: str
    service_date: str
    received_date: str
    note: str | None


class MemberRecord(BaseModel):
    mbr_id: str
    first_name: str | None
    last_name: str | None
    sex: str | None
    birth_year: int | None
    preferred_language: str | None
    phone: str | None
    care_manager: str | None
    risk_tier: int | None
    open_gaps: list[str]
    last_contact_at: datetime | None
    last_contact_outcome: str | None
    outreach_opt_out: str
    enrollment_status: str
    quality_issues: list[str]
    snapshot_date: str
    recent_claims: list[RecentClaim]


class MemberSearchResults(BaseModel):
    items: list[MemberRecord]
    limit: int
    offset: int


class MemberLookupRequest(BaseModel):
    mbr_id: str


class MemberSearchRequest(BaseModel):
    care_manager: str | None = None
    limit: int = Field(default=100, ge=1, le=500)
    offset: int = Field(default=0, ge=0)


class CareManagerWorklistRequest(BaseModel):
    care_manager: str


class OutcomeInput(BaseModel):
    mbr_id: str
    last_contact_at: datetime
    last_contact_outcome: str


class OutcomeResult(OutcomeInput):
    inserted: bool


def create_app(store: MemberStore | None = None) -> FastAPI:
    app = FastAPI(
        title="Member Export Service",
        description="Tenant-scoped service for consent-aware member export data.",
        version="0.2.0",
    )
    app.state.member_store = store

    def get_store() -> MemberStore:
        if app.state.member_store is None:
            app.state.member_store = MemberStore.from_environment()
        return app.state.member_store

    @app.get("/healthz", tags=["health"])
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/health", tags=["health"], include_in_schema=False)
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz", tags=["health"])
    def readyz() -> dict[str, str]:
        try:
            is_ready = get_store().is_ready()
        except ValueError:
            is_ready = False
        if not is_ready:
            raise HTTPException(status_code=503, detail="not ready")
        return {"status": "ready"}

    @app.post(
        "/v1/tenants/{tenant_id}/members/lookup",
        response_model=MemberRecord,
        tags=["members"],
    )
    def get_member(
        tenant_id: str, request: MemberLookupRequest
    ) -> dict[str, Any]:
        record = get_store().get_member(tenant_id, request.mbr_id)
        if record is None:
            raise HTTPException(status_code=404, detail="member not found")
        return record

    @app.post(
        "/v1/tenants/{tenant_id}/members/search",
        response_model=MemberSearchResults,
        tags=["members"],
    )
    def search_members(tenant_id: str, request: MemberSearchRequest) -> dict[str, Any]:
        items = get_store().search_members(
            tenant_id,
            care_manager=request.care_manager,
            limit=request.limit,
            offset=request.offset,
        )
        return {"items": items, "limit": request.limit, "offset": request.offset}

    @app.post(
        "/v1/tenants/{tenant_id}/worklists/care-manager",
        response_model=list[MemberRecord],
        tags=["members"],
    )
    def care_manager_worklist(
        tenant_id: str, request: CareManagerWorklistRequest
    ) -> list[dict[str, Any]]:
        return get_store().worklist(tenant_id, request.care_manager)

    @app.post(
        "/v1/tenants/{tenant_id}/outcomes",
        response_model=OutcomeResult,
        tags=["outcomes"],
    )
    def add_outcome(tenant_id: str, outcome: OutcomeInput) -> JSONResponse:
        try:
            record, inserted = get_store().add_outcome(
                tenant_id,
                outcome.mbr_id,
                outcome.last_contact_at.isoformat(),
                outcome.last_contact_outcome,
            )
        except LookupError:
            raise HTTPException(status_code=404, detail="member not found") from None
        except PermissionError:
            raise HTTPException(
                status_code=409, detail="outreach suppressed by member status or opt-out"
            ) from None
        except ValueError as error:
            raise HTTPException(status_code=422, detail=str(error)) from None
        return JSONResponse(
            status_code=201 if inserted else 200,
            content={**record, "inserted": inserted},
        )

    @app.get("/v1/tenants/{tenant_id}/admin/status", tags=["admin"])
    def admin_status(tenant_id: str) -> dict[str, Any]:
        return get_store().status(tenant_id)

    return app


app = create_app()
