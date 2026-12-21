import csv
from io import StringIO

from fastapi import APIRouter, Depends, Response

from ingest_and_merge.auth import require_tenant_api_key
from ingest_and_merge.dependencies import get_store
from ingest_and_merge.store import MemberStore
from ingest_and_merge.utils import logger


router = APIRouter(
    prefix="/v1/tenants/{tenant_id}/exports",
    tags=["exports"],
    dependencies=[Depends(require_tenant_api_key)],
)


@router.get("/quillon/sms.csv")
def export_quillon_sms(
    tenant_id: str,
    store: MemberStore = Depends(get_store),
) -> Response:
    rows = store.quillon_sms_export(tenant_id)
    output = StringIO(newline="")
    writer = csv.DictWriter(
        output,
        fieldnames=["phone_e164", "preferred_language"],
        lineterminator="\r\n",
    )
    writer.writeheader()
    writer.writerows(rows)
    logger.info(
        "quillon_sms_export_completed",
        extra={"rows_exported": len(rows)},
    )
    return Response(
        content=output.getvalue(),
        media_type="text/csv",
        headers={"Content-Disposition": 'attachment; filename="quillon-sms.csv"'},
    )
