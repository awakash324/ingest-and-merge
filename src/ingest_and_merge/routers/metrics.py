from fastapi import APIRouter, Depends
from fastapi.responses import PlainTextResponse

from ingest_and_merge.auth import require_admin_api_key
from ingest_and_merge.dependencies import get_store
from ingest_and_merge.store import MemberStore


router = APIRouter(tags=["metrics"], dependencies=[Depends(require_admin_api_key)])

METRICS = (
    ("ingest_batches_total", "counter", "Number of completed ingest batches."),
    ("rows_seen_total", "counter", "Number of rows processed by ingestion."),
    ("rows_inserted_total", "counter", "Number of rows inserted by ingestion."),
    ("rows_rejected_total", "counter", "Number of rows rejected by ingestion."),
    ("quality_issues_total", "counter", "Number of quality issues found during ingestion."),
    ("member_snapshots", "gauge", "Current number of stored member snapshots."),
    ("members", "gauge", "Current number of distinct tenant-scoped members."),
    ("claims", "gauge", "Current number of stored claims."),
    ("outcomes", "gauge", "Current number of stored outcomes."),
    ("worklist_members", "gauge", "Current number of care-manager worklist entries."),
    ("dead_letter_rows", "gauge", "Current number of quarantined source rows."),
    ("merge_decisions", "gauge", "Current number of audited merge decisions."),
)


@router.get("/metrics", response_class=PlainTextResponse)
def metrics(store: MemberStore = Depends(get_store)) -> PlainTextResponse:
    values = store.metrics()
    lines: list[str] = []
    for name, metric_type, help_text in METRICS:
        lines.extend(
            (
                f"# HELP ingest_and_merge_{name} {help_text}",
                f"# TYPE ingest_and_merge_{name} {metric_type}",
                f"ingest_and_merge_{name} {values[name]}",
            )
        )
    return PlainTextResponse("\n".join(lines) + "\n")
