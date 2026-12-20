from typing import Any

from fastapi import APIRouter, Depends, HTTPException

from ingest_and_merge.auth import require_tenant_api_key
from ingest_and_merge.dependencies import get_store
from ingest_and_merge.schemas import (
    MemberLookupRequest,
    MemberRecord,
    MemberSearchRequest,
    MemberSearchResponse,
)
from ingest_and_merge.store import MemberStore


router = APIRouter(
    prefix="/v1/tenants/{tenant_id}/members",
    tags=["members"],
    dependencies=[Depends(require_tenant_api_key)],
)


@router.post("/lookup", response_model=MemberRecord)
def lookup_member(
    tenant_id: str,
    request: MemberLookupRequest,
    store: MemberStore = Depends(get_store),
) -> dict[str, Any]:
    record = store.get_member(tenant_id, request.mbr_id)
    if record is None:
        raise HTTPException(status_code=404, detail="member not found")
    return record


@router.post("/search", response_model=MemberSearchResponse)
def search_members(
    tenant_id: str,
    request: MemberSearchRequest,
    store: MemberStore = Depends(get_store),
) -> dict[str, Any]:
    items = store.search_members(
        tenant_id,
        care_manager=request.care_manager,
        limit=request.limit,
        offset=request.offset,
    )
    return {"items": items, "limit": request.limit, "offset": request.offset}
