import hashlib
import json
import logging
import os
import re
import sqlite3
from contextlib import contextmanager
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterator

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
    invalid_gap_values = any(
        not isinstance(gap, str) or not gap.strip() for gap in gaps
    )
    normalized_gaps = sorted({gap.strip() for gap in gaps if isinstance(gap, str) and gap.strip()})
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


class MemberStore:
    def __init__(self, path: Path | str):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    @classmethod
    def from_environment(cls) -> "MemberStore":
        return cls(Path(os.environ.get("MEMBER_STORE_PATH", "data/members.sqlite3")))

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(self.path, timeout=10)
        connection.row_factory = sqlite3.Row
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    def _initialize(self) -> None:
        with self._connect() as connection:
            connection.execute("PRAGMA journal_mode = WAL")
            statements = (
                """
                CREATE TABLE IF NOT EXISTS member_snapshots (
                    tenant_id TEXT NOT NULL,
                    member_id TEXT NOT NULL,
                    snapshot_date TEXT NOT NULL,
                    payload_hash TEXT NOT NULL,
                    contact_at TEXT,
                    record_json TEXT NOT NULL,
                    PRIMARY KEY (tenant_id, member_id, snapshot_date)
                )
                """,
                """
                CREATE INDEX IF NOT EXISTS member_snapshots_lookup
                    ON member_snapshots (tenant_id, member_id, snapshot_date DESC)
                """,
                """
                CREATE TABLE IF NOT EXISTS member_snapshot_conflicts (
                    tenant_id TEXT NOT NULL,
                    member_id TEXT NOT NULL,
                    snapshot_date TEXT NOT NULL,
                    PRIMARY KEY (tenant_id, member_id, snapshot_date)
                )
                """,
                """
                CREATE TABLE IF NOT EXISTS ingest_batches (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    tenant_id TEXT NOT NULL,
                    completed_at TEXT NOT NULL,
                    rows_seen INTEGER NOT NULL,
                    rows_inserted INTEGER NOT NULL,
                    rows_rejected INTEGER NOT NULL,
                    quality_issues INTEGER NOT NULL,
                    pages_processed INTEGER NOT NULL
                )
                """,
                """
                CREATE INDEX IF NOT EXISTS ingest_batches_tenant
                    ON ingest_batches (tenant_id, id DESC)
                """,
                """
                CREATE TABLE IF NOT EXISTS rejected_rows (
                    rejection_id TEXT NOT NULL,
                    tenant_id TEXT NOT NULL,
                    reason_code TEXT NOT NULL,
                    PRIMARY KEY (tenant_id, rejection_id)
                )
                """,
                """
                CREATE TABLE IF NOT EXISTS member_claims (
                    claim_id TEXT NOT NULL,
                    tenant_id TEXT NOT NULL,
                    member_id TEXT NOT NULL,
                    code TEXT NOT NULL,
                    service_date TEXT NOT NULL,
                    received_date TEXT NOT NULL,
                    note TEXT,
                    PRIMARY KEY (tenant_id, claim_id)
                )
                """,
                """
                CREATE INDEX IF NOT EXISTS member_claims_member
                    ON member_claims (tenant_id, member_id, received_date DESC, service_date DESC)
                """,
                """
                CREATE TABLE IF NOT EXISTS member_outcomes (
                    outcome_id TEXT NOT NULL,
                    tenant_id TEXT NOT NULL,
                    member_id TEXT NOT NULL,
                    occurred_at TEXT NOT NULL,
                    outcome TEXT NOT NULL,
                    PRIMARY KEY (tenant_id, outcome_id)
                )
                """,
                """
                CREATE INDEX IF NOT EXISTS member_outcomes_member
                    ON member_outcomes (tenant_id, member_id, occurred_at DESC, outcome_id DESC)
                """,
            )
            for statement in statements:
                connection.execute(statement)

    def is_ready(self) -> bool:
        try:
            with self._connect() as connection:
                connection.execute("SELECT 1 FROM member_snapshots LIMIT 1").fetchone()
            return True
        except sqlite3.Error:
            return False

    def ingest_files(self, tenant_id: str, paths: Iterable[Path | str]) -> dict[str, int]:
        documents = []
        for path in paths:
            with Path(path).open("r", encoding="utf-8-sig") as stream:
                documents.append(json.load(stream))
        return self.ingest_pages(tenant_id, documents)

    def ingest_pages(
        self, tenant_id: str, documents: Iterable[dict[str, Any]]
    ) -> dict[str, int]:
        tenant_id = tenant_id.strip()
        if not tenant_id:
            raise ValueError("tenant_id must not be empty")
        page_list = list(documents)
        rows_seen = rows_inserted = rows_rejected = quality_issues = 0
        inserted_keys_this_batch: set[tuple[str, str, str]] = set()
        with self._connect() as connection:
            for document in page_list:
                if not isinstance(document, dict) or set(document) != PAGE_FIELDS:
                    data = document.get("data") if isinstance(document, dict) else None
                    page_identity = hashlib.sha256(
                        json.dumps(document, sort_keys=True, separators=(",", ":")).encode("utf-8")
                    ).hexdigest()
                    invalid_rows = data if isinstance(data, list) else [document]
                    for row_index, raw_row in enumerate(invalid_rows):
                        rows_seen += 1
                        rows_rejected += 1
                        self._record_rejection(
                            connection, tenant_id, page_identity, row_index, raw_row, "invalid_page_shape"
                        )
                    continue

                try:
                    snapshot_date = _iso_date(document["snapshot_date"])
                    page = document["page"]
                    page_size = document["page_size"]
                    total_pages = document["total_pages"]
                    next_page = document["next_page"]
                    data = document["data"]
                    if (
                        isinstance(page, bool)
                        or not isinstance(page, int)
                        or page < 1
                        or isinstance(page_size, bool)
                        or not isinstance(page_size, int)
                        or page_size < 0
                        or isinstance(total_pages, bool)
                        or not isinstance(total_pages, int)
                        or total_pages < page
                        or (next_page is not None and (
                            isinstance(next_page, bool)
                            or not isinstance(next_page, int)
                            or next_page < 1
                            or next_page > total_pages
                        ))
                        or not isinstance(data, list)
                        or len(data) > page_size
                    ):
                        raise ValueError("invalid_page_metadata")
                except (TypeError, ValueError):
                    data = document.get("data")
                    invalid_rows = data if isinstance(data, list) else [document]
                    page_identity = hashlib.sha256(
                        json.dumps(document, sort_keys=True, separators=(",", ":")).encode("utf-8")
                    ).hexdigest()
                    for row_index, raw_row in enumerate(invalid_rows):
                        rows_seen += 1
                        rows_rejected += 1
                        self._record_rejection(
                            connection, tenant_id, page_identity, row_index, raw_row, "invalid_page_metadata"
                        )
                    continue

                for row_index, source_row in enumerate(data):
                    rows_seen += 1
                    try:
                        normalized, row_issues = _normalize_row(source_row, snapshot_date)
                    except (TypeError, ValueError) as error:
                        rows_rejected += 1
                        self._record_rejection(
                            connection,
                            tenant_id,
                            f"{snapshot_date}:{page}",
                            row_index,
                            source_row,
                            str(error) if str(error) else "invalid_row",
                        )
                        continue
                    serialized = json.dumps(normalized, sort_keys=True, separators=(",", ":"))
                    payload_hash = hashlib.sha256(serialized.encode("utf-8")).hexdigest()
                    member_id = normalized["mbr_id"]
                    snapshot_conflict = connection.execute(
                        """
                        SELECT 1 FROM member_snapshot_conflicts
                        WHERE tenant_id = ? AND member_id = ? AND snapshot_date = ?
                        """,
                        (tenant_id, member_id, snapshot_date),
                    ).fetchone()
                    if snapshot_conflict:
                        rows_rejected += 1
                        self._record_rejection(
                            connection,
                            tenant_id,
                            f"{snapshot_date}:{page}",
                            row_index,
                            source_row,
                            "same_snapshot_conflict",
                        )
                        continue

                    existing = connection.execute(
                        """
                        SELECT payload_hash, record_json FROM member_snapshots
                        WHERE tenant_id = ? AND member_id = ? AND snapshot_date = ?
                        """,
                        (tenant_id, member_id, snapshot_date),
                    ).fetchone()
                    if existing:
                        if existing["payload_hash"] == payload_hash:
                            continue
                        snapshot_key = (tenant_id, member_id, snapshot_date)
                        if snapshot_key in inserted_keys_this_batch:
                            rows_inserted -= 1
                            quality_issues -= len(
                                json.loads(existing["record_json"])["quality_issues"]
                            )
                            inserted_keys_this_batch.remove(snapshot_key)
                        connection.execute(
                            """
                            DELETE FROM member_snapshots
                            WHERE tenant_id = ? AND member_id = ? AND snapshot_date = ?
                            """,
                            (tenant_id, member_id, snapshot_date),
                        )
                        connection.execute(
                            """
                            INSERT OR IGNORE INTO member_snapshot_conflicts (
                                tenant_id, member_id, snapshot_date
                            ) VALUES (?, ?, ?)
                            """,
                            (tenant_id, member_id, snapshot_date),
                        )
                        self._record_rejection(
                            connection,
                            tenant_id,
                            f"{snapshot_date}:conflict",
                            -1,
                            json.loads(existing["record_json"]),
                            "same_snapshot_conflict",
                        )
                        self._record_rejection(
                            connection,
                            tenant_id,
                            f"{snapshot_date}:{page}",
                            row_index,
                            source_row,
                            "same_snapshot_conflict",
                        )
                        rows_rejected += 1
                        continue

                    connection.execute(
                        """
                        INSERT INTO member_snapshots (
                            tenant_id, member_id, snapshot_date, payload_hash, contact_at, record_json
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (
                            tenant_id,
                            member_id,
                            snapshot_date,
                            payload_hash,
                            normalized["last_contact_at"],
                            serialized,
                        ),
                    )
                    rows_inserted += 1
                    inserted_keys_this_batch.add((tenant_id, member_id, snapshot_date))
                    quality_issues += len(row_issues)

            completed_at = datetime.now(timezone.utc).isoformat()
            connection.execute(
                """
                INSERT INTO ingest_batches (
                    tenant_id, completed_at, rows_seen, rows_inserted, rows_rejected,
                    quality_issues, pages_processed
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    tenant_id,
                    completed_at,
                    rows_seen,
                    rows_inserted,
                    rows_rejected,
                    quality_issues,
                    len(page_list),
                ),
            )

        logger.info(
            "member_export_ingest_completed",
            extra={
                "rows_seen": rows_seen,
                "rows_inserted": rows_inserted,
                "rows_rejected": rows_rejected,
                "pages_processed": len(page_list),
            },
        )
        return {
            "rows_seen": rows_seen,
            "rows_inserted": rows_inserted,
            "rows_rejected": rows_rejected,
            "quality_issues": quality_issues,
            "pages_processed": len(page_list),
        }

    @staticmethod
    def _record_rejection(
        connection: sqlite3.Connection,
        tenant_id: str,
        page_identity: str,
        row_index: int,
        raw_row: Any,
        reason_code: str,
    ) -> None:
        raw_json = json.dumps(raw_row, sort_keys=True, separators=(",", ":"))
        rejection_id = hashlib.sha256(
            f"{page_identity}\0{row_index}\0{reason_code}\0{raw_json}".encode("utf-8")
        ).hexdigest()
        connection.execute(
            """
            INSERT OR IGNORE INTO rejected_rows (rejection_id, tenant_id, reason_code)
            VALUES (?, ?, ?)
            """,
            (rejection_id, tenant_id, reason_code),
        )

    def ingest_claims(self, tenant_id: str, document: Any) -> dict[str, int]:
        tenant_id = tenant_id.strip()
        if not tenant_id:
            raise ValueError("tenant_id must not be empty")
        rows = document.get("data") if isinstance(document, dict) else None
        rows = rows if isinstance(rows, list) else [document]
        rows_seen = rows_inserted = rows_rejected = 0
        with self._connect() as connection:
            for row_index, row in enumerate(rows):
                rows_seen += 1
                try:
                    if not isinstance(row, dict) or set(row) != {
                        "mbr_id",
                        "code",
                        "service_date",
                        "received_date",
                        "note",
                    }:
                        raise ValueError("invalid_claim_shape")
                    member_id = _text(row["mbr_id"])
                    code = _text(row["code"])
                    service_date = _iso_date(row["service_date"])
                    received_date = _iso_date(row["received_date"])
                    note = _text(row["note"])
                    if not member_id or not code:
                        raise ValueError("invalid_claim_required_value")
                except (TypeError, ValueError) as error:
                    rows_rejected += 1
                    self._record_rejection(
                        connection,
                        tenant_id,
                        "recent_claims",
                        row_index,
                        row,
                        str(error) if str(error) else "invalid_claim",
                    )
                    continue
                claim = {
                    "mbr_id": member_id,
                    "code": code,
                    "service_date": service_date,
                    "received_date": received_date,
                    "note": note,
                }
                serialized = json.dumps(claim, sort_keys=True, separators=(",", ":"))
                claim_id = hashlib.sha256(serialized.encode("utf-8")).hexdigest()
                cursor = connection.execute(
                    """
                    INSERT OR IGNORE INTO member_claims (
                        claim_id, tenant_id, member_id, code, service_date, received_date, note
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        claim_id,
                        tenant_id,
                        member_id,
                        code,
                        service_date,
                        received_date,
                        note,
                    ),
                )
                rows_inserted += cursor.rowcount

            completed_at = datetime.now(timezone.utc).isoformat()
            connection.execute(
                """
                INSERT INTO ingest_batches (
                    tenant_id, completed_at, rows_seen, rows_inserted, rows_rejected,
                    quality_issues, pages_processed
                ) VALUES (?, ?, ?, ?, ?, 0, 0)
                """,
                (tenant_id, completed_at, rows_seen, rows_inserted, rows_rejected),
            )

        logger.info(
            "member_claims_ingest_completed",
            extra={
                "rows_seen": rows_seen,
                "rows_inserted": rows_inserted,
                "rows_rejected": rows_rejected,
                "pages_processed": 0,
            },
        )
        return {
            "rows_seen": rows_seen,
            "rows_inserted": rows_inserted,
            "rows_rejected": rows_rejected,
            "quality_issues": 0,
            "pages_processed": 0,
        }

    def _claims_for_tenant(self, tenant_id: str) -> dict[str, list[dict[str, Any]]]:
        with self._connect() as connection:
            rows = connection.execute(
                """
                SELECT member_id, code, service_date, received_date, note
                FROM member_claims
                WHERE tenant_id = ?
                ORDER BY member_id, received_date DESC, service_date DESC, code
                """,
                (tenant_id,),
            ).fetchall()
        claims: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            claims.setdefault(row["member_id"], []).append(
                {
                    "code": row["code"],
                    "service_date": row["service_date"],
                    "received_date": row["received_date"],
                    "note": row["note"],
                }
            )
        return claims

    def add_outcome(
        self, tenant_id: str, member_id: str, occurred_at: Any, outcome: Any
    ) -> tuple[dict[str, str], bool]:
        tenant_id = tenant_id.strip()
        member_id = _text(member_id)
        occurred_at = _iso_datetime(occurred_at)
        outcome = _text(outcome)
        if not tenant_id or not member_id or not occurred_at or not outcome:
            raise ValueError("tenant, member, event time, and outcome are required")

        payload = {
            "mbr_id": member_id,
            "last_contact_at": occurred_at,
            "last_contact_outcome": outcome,
        }
        outcome_id = hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            member = next(
                (record for record in self._members(tenant_id) if record["mbr_id"] == member_id),
                None,
            )
            if member is None:
                raise LookupError("member not found")
            if (
                member["outreach_opt_out"] != "not_opted_out"
                or member["enrollment_status"] != "active"
            ):
                raise PermissionError("outreach suppressed by member status or opt-out")
            cursor = connection.execute(
                """
                INSERT OR IGNORE INTO member_outcomes (
                    outcome_id, tenant_id, member_id, occurred_at, outcome
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (outcome_id, tenant_id, member_id, occurred_at, outcome),
            )
        inserted = cursor.rowcount == 1
        if inserted:
            logger.info("member_outcome_stored", extra={"rows_inserted": 1})
        return payload, inserted

    def _outcomes_for_tenant(self, tenant_id: str) -> dict[str, list[dict[str, Any]]]:
        with self._connect() as connection:
            rows = connection.execute(
                """
                SELECT member_id, outcome_id, occurred_at, outcome
                FROM member_outcomes
                WHERE tenant_id = ?
                ORDER BY member_id, occurred_at DESC, outcome_id DESC
                """,
                (tenant_id,),
            ).fetchall()
        outcomes: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            outcomes.setdefault(row["member_id"], []).append(dict(row))
        return outcomes

    def _members(self, tenant_id: str) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                """
                SELECT member_id, snapshot_date, payload_hash, contact_at, record_json
                FROM member_snapshots
                WHERE tenant_id = ?
                ORDER BY member_id, snapshot_date DESC
                """,
                (tenant_id,),
            ).fetchall()

        grouped: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            grouped.setdefault(row["member_id"], []).append(row)

        results: list[dict[str, Any]] = []
        claims_by_member = self._claims_for_tenant(tenant_id)
        outcomes_by_member = self._outcomes_for_tenant(tenant_id)
        for member_id, snapshots in grouped.items():
            latest_snapshot = snapshots[0]
            profile = json.loads(latest_snapshot["record_json"])
            contact_candidates = [
                (
                    snapshot["contact_at"],
                    snapshot["payload_hash"],
                    json.loads(snapshot["record_json"])["last_contact_outcome"],
                    json.loads(snapshot["record_json"])["quality_issues"],
                )
                for snapshot in snapshots
                if snapshot["contact_at"] is not None
            ]
            contact_candidates.extend(
                (
                    outcome["occurred_at"],
                    outcome["outcome_id"],
                    outcome["outcome"],
                    [],
                )
                for outcome in outcomes_by_member.get(member_id, [])
            )
            if contact_candidates:
                latest_contact = max(contact_candidates, key=lambda event: (event[0], event[1]))
                profile["last_contact_at"] = latest_contact[0]
                profile["last_contact_outcome"] = latest_contact[2]
                profile["quality_issues"] = sorted(
                    set(profile["quality_issues"]) | set(latest_contact[3])
                )
            else:
                profile["last_contact_at"] = None
                profile["last_contact_outcome"] = None
            profile["snapshot_date"] = latest_snapshot["snapshot_date"]
            profile["recent_claims"] = claims_by_member.get(member_id, [])
            results.append(profile)
        return results

    @staticmethod
    def _redact_phone(member: dict[str, Any]) -> dict[str, Any]:
        if (
            member["outreach_opt_out"] != "not_opted_out"
            or member["enrollment_status"] != "active"
        ):
            return {**member, "phone": None}
        return member

    def get_member(self, tenant_id: str, member_id: str) -> dict[str, Any] | None:
        member = next((row for row in self._members(tenant_id) if row["mbr_id"] == member_id), None)
        return self._redact_phone(member) if member is not None else None

    def search_members(
        self, tenant_id: str, care_manager: str | None, limit: int, offset: int
    ) -> list[dict[str, Any]]:
        members = [
            member
            for member in self._members(tenant_id)
            if care_manager is None or member["care_manager"] == care_manager
        ]
        members.sort(key=lambda member: member["mbr_id"])
        return [self._redact_phone(member) for member in members[offset : offset + limit]]

    def worklist(self, tenant_id: str, care_manager: str) -> list[dict[str, Any]]:
        members = [
            member
            for member in self._members(tenant_id)
            if member["care_manager"] == care_manager
            and member["outreach_opt_out"] == "not_opted_out"
            and member["enrollment_status"] == "active"
        ]
        return sorted(
            members,
            key=lambda member: (
                -(member["risk_tier"] or 0),
                -len(member["open_gaps"]),
                member["last_contact_at"] or "",
                member["mbr_id"],
            ),
        )

    def status(self, tenant_id: str) -> dict[str, Any]:
        with self._connect() as connection:
            records_loaded = connection.execute(
                """
                SELECT
                    (SELECT COUNT(*) FROM member_snapshots WHERE tenant_id = ?) +
                    (SELECT COUNT(*) FROM member_claims WHERE tenant_id = ?) +
                    (SELECT COUNT(*) FROM member_outcomes WHERE tenant_id = ?)
                """,
                (tenant_id, tenant_id, tenant_id),
            ).fetchone()[0]
            member_records_loaded = connection.execute(
                "SELECT COUNT(*) FROM member_snapshots WHERE tenant_id = ?", (tenant_id,)
            ).fetchone()[0]
            claims_loaded = connection.execute(
                "SELECT COUNT(*) FROM member_claims WHERE tenant_id = ?", (tenant_id,)
            ).fetchone()[0]
            outcomes_loaded = connection.execute(
                "SELECT COUNT(*) FROM member_outcomes WHERE tenant_id = ?", (tenant_id,)
            ).fetchone()[0]
            members_loaded = connection.execute(
                """
                SELECT COUNT(*) FROM (
                    SELECT tenant_id, member_id FROM member_snapshots WHERE tenant_id = ?
                    GROUP BY tenant_id, member_id
                ) AS tenant_members
                """,
                (tenant_id,),
            ).fetchone()[0]
            latest = connection.execute(
                """
                SELECT completed_at, rows_rejected, quality_issues
                FROM ingest_batches WHERE tenant_id = ? ORDER BY id DESC LIMIT 1
                """,
                (tenant_id,),
            ).fetchone()
            rejected = connection.execute(
                "SELECT COUNT(*) FROM rejected_rows WHERE tenant_id = ?", (tenant_id,)
            ).fetchone()[0]
            quality_issues = connection.execute(
                "SELECT COALESCE(SUM(quality_issues), 0) FROM ingest_batches WHERE tenant_id = ?",
                (tenant_id,),
            ).fetchone()[0]
        return {
            "records_loaded": records_loaded,
            "member_records_loaded": member_records_loaded,
            "claims_loaded": claims_loaded,
            "outcomes_loaded": outcomes_loaded,
            "members_loaded": members_loaded,
            "last_ingest": latest["completed_at"] if latest else None,
            "last_ingest_rejected_rows": latest["rows_rejected"] if latest else 0,
            "rejected_rows": rejected,
            "quality_issues": quality_issues,
        }
