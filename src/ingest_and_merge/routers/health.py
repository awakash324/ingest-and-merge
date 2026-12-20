from fastapi import APIRouter, Depends, HTTPException

from ingest_and_merge.dependencies import get_store
from ingest_and_merge.schemas import HealthResponse
from ingest_and_merge.store import MemberStore


router = APIRouter(tags=["health"])


@router.get("/healthz", response_model=HealthResponse)
@router.get("/health", response_model=HealthResponse, include_in_schema=False)
def health() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz", response_model=HealthResponse)
def ready(store: MemberStore = Depends(get_store)) -> dict[str, str]:
    if not store.is_ready():
        raise HTTPException(status_code=503, detail="not ready")
    return {"status": "ready"}
