import json
import logging
import re
from datetime import date, datetime, timezone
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
                }
                else "service_event"
            ),
        }
        for key in ("rows_seen", "rows_inserted", "rows_rejected", "pages_processed"):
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


PAGE_FIELDS = {"snapshot_date", "page", "page_size", "total_pages", "next_page", "data"}
OPT_OUT_VALUES = {
    "yes": "opted_out",
    "y": "opted_out",
    "true": "opted_out",
    "1": "opted_out",
    "no": "not_opted_out",
    "n": "not_opted_out",
    "false": "not_opted_out",
    "0": "not_opted_out",
    "": "unknown",
}
ENROLLMENT_VALUES = {"active", "deceased", "pending"}
PHONE_PATTERN = re.compile(r"^\+?[0-9][0-9 .()\-]*$")


def _text(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("invalid_text")
    return value.strip() or None


def _iso_date(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError("invalid_snapshot_date")
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError("invalid_snapshot_date")
    return parsed.isoformat()


def _iso_datetime(value: Any) -> str | None:
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise ValueError("invalid_datetime")
    parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("timezone_required")
    return parsed.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _optional_integer(value: Any) -> int | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("invalid_integer")
    return value


def _normalize_opt_out(value: Any) -> str:
    if value is None or value == "":
        return "unknown"
    if isinstance(value, bool):
        return "opted_out" if value else "not_opted_out"
    if isinstance(value, int) and value in (0, 1):
        return "opted_out" if value == 1 else "not_opted_out"
    if isinstance(value, str):
        normalized = OPT_OUT_VALUES.get(value.strip().casefold())
        if normalized is not None:
            return normalized
    raise ValueError("invalid_opt_out")


def _normalize_row(row: Any, snapshot_date: str) -> tuple[dict[str, Any], list[str]]:
    if not isinstance(row, dict) or "mbr_id" not in row:
        raise ValueError("missing_required_mbr_id")
    quality_issues: list[str] = []

    try:
        mbr_id = _text(row["mbr_id"])
    except ValueError:
        mbr_id = None
    if not mbr_id:
        raise ValueError("missing_required_mbr_id")

    def optional_text(field: str) -> str | None:
        try:
            return _text(row.get(field))
        except ValueError:
            quality_issues.append(f"invalid_{field}")
            return None

    raw_enrollment_status = row.get("enrollment_status")
    enrollment_status = optional_text("enrollment_status")
    enrollment_status = enrollment_status.casefold() if enrollment_status else None
    if enrollment_status not in ENROLLMENT_VALUES:
        quality_issues.append(
            "missing_enrollment_status"
            if raw_enrollment_status is None or raw_enrollment_status == ""
            else "invalid_enrollment_status"
        )
        enrollment_status = "unknown"

    try:
        opt_out = _normalize_opt_out(row.get("outreach_opt_out"))
    except ValueError:
        opt_out = "unknown"
        quality_issues.append("invalid_opt_out")
    if "outreach_opt_out" not in row:
        quality_issues.append("missing_opt_out")

    try:
        risk_tier = _optional_integer(row.get("risk_tier"))
    except ValueError:
        risk_tier = None
        quality_issues.append("invalid_risk_tier")
    if risk_tier is None:
        if "risk_tier" not in row or row.get("risk_tier") in ("", None):
            quality_issues.append("missing_risk_tier")
    elif risk_tier not in (1, 2, 3, 4):
        risk_tier = None
        quality_issues.append("invalid_risk_tier")

    try:
        birth_year = _optional_integer(row.get("birth_year"))
    except ValueError:
        birth_year = None
        quality_issues.append("invalid_birth_year")

    gaps = row.get("open_gaps")
    if gaps is None or gaps == "":
        gaps = []
        if "open_gaps" not in row:
            quality_issues.append("missing_open_gaps")
    if not isinstance(gaps, list):
        gaps = []
        quality_issues.append("invalid_open_gaps")
    invalid_gap_values = any(not isinstance(gap, str) or not gap.strip() for gap in gaps)
    normalized_gaps = sorted(
        {gap.strip() for gap in gaps if isinstance(gap, str) and gap.strip()}
    )
    if invalid_gap_values:
        quality_issues.append("invalid_open_gaps")

    contact_outcome = optional_text("last_contact_outcome")
    try:
        contact_at = _iso_datetime(row.get("last_contact_at"))
    except (TypeError, ValueError):
        contact_at = None
        quality_issues.append("invalid_last_contact_at")

    phone = row.get("phone")
    if phone is not None and not isinstance(phone, str):
        phone = None
        quality_issues.append("invalid_phone")
    elif isinstance(phone, str):
        phone = phone.strip() or None
        if phone is not None and (
            PHONE_PATTERN.fullmatch(phone) is None
            or not 8 <= sum(character.isdigit() for character in phone) <= 15
        ):
            phone = None
            quality_issues.append("invalid_phone")
    if contact_at is not None and date.fromisoformat(contact_at[:10]) > date.fromisoformat(snapshot_date):
        quality_issues.append("contact_after_snapshot_date")

    normalized = {
        "mbr_id": mbr_id,
        "first_name": optional_text("first_name"),
        "last_name": optional_text("last_name"),
        "sex": optional_text("sex"),
        "birth_year": birth_year,
        "preferred_language": optional_text("preferred_language"),
        "phone": phone,
        "care_manager": optional_text("care_manager"),
        "risk_tier": risk_tier,
        "open_gaps": normalized_gaps,
        "last_contact_at": contact_at,
        "last_contact_outcome": contact_outcome,
        "outreach_opt_out": opt_out,
        "enrollment_status": enrollment_status,
        "quality_issues": sorted(set(quality_issues)),
    }
    return normalized, sorted(set(quality_issues))
