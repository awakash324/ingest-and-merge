from typing import Any

from fastapi import APIRouter, Depends

from ingest_and_merge.dependencies import get_store
from ingest_and_merge.schemas import AdminStatusResponse
from ingest_and_merge.store import MemberStore


router = APIRouter(prefix="/v1/tenants/{tenant_id}/admin", tags=["admin"])


@router.get("/status", response_model=AdminStatusResponse)
def admin_status(
    tenant_id: str, store: MemberStore = Depends(get_store)
) -> dict[str, Any]:
    return store.status(tenant_id)
