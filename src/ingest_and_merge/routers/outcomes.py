from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import JSONResponse

from ingest_and_merge.auth import require_tenant_api_key
from ingest_and_merge.dependencies import get_store
from ingest_and_merge.schemas import OutcomeRequest, OutcomeResponse
from ingest_and_merge.store import MemberStore


router = APIRouter(
    prefix="/v1/tenants/{tenant_id}/outcomes",
    tags=["outcomes"],
    dependencies=[Depends(require_tenant_api_key)],
)


@router.post("", response_model=OutcomeResponse)
def add_outcome(
    tenant_id: str,
    outcome: OutcomeRequest,
    store: MemberStore = Depends(get_store),
) -> JSONResponse:
    try:
        record, inserted = store.add_outcome(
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
