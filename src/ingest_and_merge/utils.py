import json
import logging
from datetime import datetime, timezone
from typing import Any


logger = logging.getLogger("ingest_and_merge")


class SafeJsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "level": record.levelname.lower(),
            "event": (
                record.getMessage()
                if record.getMessage()
                in {
                    "member_export_ingest_completed",
                    "member_claims_ingest_completed",
                    "member_export_ingest_failed",
                    "member_outcome_stored",
                    "quillon_sms_export_completed",
                }
                else "service_event"
            ),
        }
        for key in (
            "rows_seen",
            "rows_inserted",
            "rows_rejected",
            "pages_processed",
            "rows_exported",
        ):
            value = getattr(record, key, None)
            if isinstance(value, int):
                entry[key] = value
        error_type = getattr(record, "error_type", None)
        if error_type in {"OSError", "ValueError", "SourceApiError", "OperationalError"}:
            entry["error_type"] = error_type
        return json.dumps(entry, separators=(",", ":"))


if not logger.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(SafeJsonFormatter())
    logger.addHandler(handler)
logger.setLevel(logging.INFO)
logger.propagate = False
