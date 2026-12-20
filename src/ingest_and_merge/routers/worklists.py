from typing import Any

from fastapi import APIRouter, Depends

from ingest_and_merge.dependencies import get_store
from ingest_and_merge.schemas import CareManagerWorklistRequest, MemberRecord
from ingest_and_merge.store import MemberStore


router = APIRouter(prefix="/v1/tenants/{tenant_id}/worklists", tags=["worklists"])


@router.post("/care-manager", response_model=list[MemberRecord])
def care_manager_worklist(
    tenant_id: str,
    request: CareManagerWorklistRequest,
    store: MemberStore = Depends(get_store),
) -> list[dict[str, Any]]:
    return store.worklist(tenant_id, request.care_manager)
