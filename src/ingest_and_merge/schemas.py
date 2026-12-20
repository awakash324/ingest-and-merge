from datetime import datetime

from pydantic import BaseModel, Field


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


class MemberLookupRequest(BaseModel):
    mbr_id: str


class MemberSearchRequest(BaseModel):
    care_manager: str | None = None
    limit: int = Field(default=100, ge=1, le=500)
    offset: int = Field(default=0, ge=0)


class MemberSearchResponse(BaseModel):
    items: list[MemberRecord]
    limit: int
    offset: int


class CareManagerWorklistRequest(BaseModel):
    care_manager: str


class OutcomeRequest(BaseModel):
    mbr_id: str
    last_contact_at: datetime
    last_contact_outcome: str


class OutcomeResponse(BaseModel):
    mbr_id: str
    last_contact_at: datetime
    last_contact_outcome: str
    inserted: bool


class HealthResponse(BaseModel):
    status: str


class AdminStatusResponse(BaseModel):
    records_loaded: int
    member_records_loaded: int
    claims_loaded: int
    outcomes_loaded: int
    members_loaded: int
    last_ingest: datetime | None
    last_ingest_rejected_rows: int
    rejected_rows: int
    quality_issues: int
