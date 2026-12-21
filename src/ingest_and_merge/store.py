import hashlib
import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator

from ingest_and_merge.normalization import (
    PAGE_FIELDS,
    PHONE_PATTERN,
    _iso_date,
    _iso_datetime,
    _normalize_row,
    _text,
)
from ingest_and_merge.utils import (
    logger,
)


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
                CREATE TABLE IF NOT EXISTS dead_letter_rows (
                    tenant_id TEXT NOT NULL,
                    rejection_id TEXT NOT NULL,
                    source_identity TEXT NOT NULL,
                    row_index INTEGER NOT NULL,
                    reason_code TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    received_at TEXT NOT NULL,
                    PRIMARY KEY (tenant_id, rejection_id)
                )
                """,
                """
                CREATE INDEX IF NOT EXISTS dead_letter_rows_tenant_time
                    ON dead_letter_rows (tenant_id, received_at DESC)
                """,
                """
                CREATE TABLE IF NOT EXISTS merge_decisions (
                    decision_id TEXT NOT NULL,
                    tenant_id TEXT NOT NULL,
                    member_id TEXT NOT NULL,
                    decision_type TEXT NOT NULL,
                    snapshot_date TEXT,
                    event_time TEXT,
                    incoming_hash TEXT,
                    compared_hash TEXT,
                    selected_hash TEXT,
                    reason_code TEXT NOT NULL,
                    decided_at TEXT NOT NULL,
                    PRIMARY KEY (tenant_id, decision_id)
                )
                """,
                """
                CREATE INDEX IF NOT EXISTS merge_decisions_member_time
                    ON merge_decisions (tenant_id, member_id, decided_at DESC)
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
                """
                CREATE TABLE IF NOT EXISTS care_manager_worklist (
                    tenant_id TEXT NOT NULL,
                    care_manager TEXT NOT NULL,
                    member_id TEXT NOT NULL,
                    risk_priority INTEGER NOT NULL,
                    gap_count INTEGER NOT NULL,
                    last_contact_at TEXT,
                    member_json TEXT NOT NULL,
                    PRIMARY KEY (tenant_id, member_id)
                )
                """,
                """
                CREATE INDEX IF NOT EXISTS care_manager_worklist_order
                    ON care_manager_worklist (
                        tenant_id, care_manager, risk_priority DESC, gap_count DESC,
                        last_contact_at, member_id
                    )
                """,
                """
                CREATE TABLE IF NOT EXISTS projection_state (
                    projection_name TEXT PRIMARY KEY,
                    initialized INTEGER NOT NULL
                )
                """,
            )
            for statement in statements:
                connection.execute(statement)
            initialized = connection.execute(
                """
                SELECT initialized FROM projection_state
                WHERE projection_name = 'care_manager_worklist'
                """
            ).fetchone()
            if initialized is None:
                cursor = connection.execute(
                    """
                    SELECT tenant_id, member_id
                    FROM member_snapshots
                    GROUP BY tenant_id, member_id
                    ORDER BY tenant_id, member_id
                    """
                )
                tenant_id = None
                member_ids: list[str] = []
                for row in cursor:
                    if tenant_id is not None and row["tenant_id"] != tenant_id:
                        self._refresh_worklist(connection, tenant_id, member_ids)
                        member_ids = []
                    tenant_id = row["tenant_id"]
                    member_ids.append(row["member_id"])
                    if len(member_ids) == 400:
                        self._refresh_worklist(connection, tenant_id, member_ids)
                        member_ids = []
                if tenant_id is not None:
                    self._refresh_worklist(connection, tenant_id, member_ids)
                connection.execute(
                    """
                    INSERT INTO projection_state (projection_name, initialized)
                    VALUES ('care_manager_worklist', 1)
                    """
                )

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
        changed_member_ids: set[str] = set()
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
                        or (
                            next_page is not None
                            and (
                                isinstance(next_page, bool)
                                or (
                                    isinstance(next_page, int)
                                    and (next_page < 1 or next_page > total_pages)
                                )
                                or (
                                    isinstance(next_page, str)
                                    and not next_page.strip()
                                )
                                or not isinstance(next_page, (int, str))
                            )
                        )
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
                        self._record_merge_decision(
                            connection,
                            tenant_id=tenant_id,
                            member_id=member_id,
                            decision_type="snapshot_conflict_rejected",
                            snapshot_date=snapshot_date,
                            incoming_hash=payload_hash,
                            reason_code="snapshot_key_already_conflicted",
                        )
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
                            self._record_merge_decision(
                                connection,
                                tenant_id=tenant_id,
                                member_id=member_id,
                                decision_type="duplicate_snapshot_ignored",
                                snapshot_date=snapshot_date,
                                incoming_hash=payload_hash,
                                compared_hash=existing["payload_hash"],
                                selected_hash=existing["payload_hash"],
                                reason_code="identical_snapshot_payload",
                            )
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
                        changed_member_ids.add(member_id)
                        connection.execute(
                            """
                            INSERT OR IGNORE INTO member_snapshot_conflicts (
                                tenant_id, member_id, snapshot_date
                            ) VALUES (?, ?, ?)
                            """,
                            (tenant_id, member_id, snapshot_date),
                        )
                        self._record_merge_decision(
                            connection,
                            tenant_id=tenant_id,
                            member_id=member_id,
                            decision_type="snapshot_conflict",
                            snapshot_date=snapshot_date,
                            incoming_hash=payload_hash,
                            compared_hash=existing["payload_hash"],
                            reason_code="same_date_payload_conflict",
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

                    previous_profile = connection.execute(
                        """
                        SELECT snapshot_date, payload_hash
                        FROM member_snapshots
                        WHERE tenant_id = ? AND member_id = ?
                        ORDER BY snapshot_date DESC LIMIT 1
                        """,
                        (tenant_id, member_id),
                    ).fetchone()
                    profile_selected = (
                        previous_profile is None
                        or snapshot_date > previous_profile["snapshot_date"]
                    )
                    self._record_merge_decision(
                        connection,
                        tenant_id=tenant_id,
                        member_id=member_id,
                        decision_type="profile_candidate_evaluated",
                        snapshot_date=snapshot_date,
                        incoming_hash=payload_hash,
                        compared_hash=(
                            previous_profile["payload_hash"] if previous_profile else None
                        ),
                        selected_hash=(
                            payload_hash
                            if profile_selected
                            else previous_profile["payload_hash"]
                        ),
                        reason_code=(
                            "first_snapshot_selected"
                            if previous_profile is None
                            else "incoming_newer_snapshot"
                            if profile_selected
                            else "existing_newer_snapshot"
                        ),
                    )
                    contact_at = normalized["last_contact_at"]
                    if contact_at is not None:
                        previous_contact = self._latest_contact_event(
                            connection, tenant_id, member_id
                        )
                        contact_selected = (
                            previous_contact is None
                            or (contact_at, payload_hash)
                            > (
                                previous_contact["event_time"],
                                previous_contact["event_hash"],
                            )
                        )
                        if previous_contact is None:
                            contact_reason = "first_contact_selected"
                        elif contact_at > previous_contact["event_time"]:
                            contact_reason = "incoming_newer_contact"
                        elif contact_at < previous_contact["event_time"]:
                            contact_reason = "existing_newer_contact"
                        elif contact_selected:
                            contact_reason = "incoming_hash_tiebreak_won"
                        else:
                            contact_reason = "existing_hash_tiebreak_won"
                        self._record_merge_decision(
                            connection,
                            tenant_id=tenant_id,
                            member_id=member_id,
                            decision_type="contact_candidate_evaluated",
                            event_time=contact_at,
                            incoming_hash=payload_hash,
                            compared_hash=(
                                previous_contact["event_hash"]
                                if previous_contact
                                else None
                            ),
                            selected_hash=(
                                payload_hash
                                if contact_selected
                                else previous_contact["event_hash"]
                            ),
                            reason_code=contact_reason,
                        )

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
                    changed_member_ids.add(member_id)
                    quality_issues += len(row_issues)
                    self._record_merge_decision(
                        connection,
                        tenant_id=tenant_id,
                        member_id=member_id,
                        decision_type="snapshot_accepted",
                        snapshot_date=snapshot_date,
                        incoming_hash=payload_hash,
                        selected_hash=payload_hash,
                        reason_code="first_payload_for_snapshot_date",
                    )

            self._refresh_worklist(connection, tenant_id, changed_member_ids)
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
        connection.execute(
            """
            INSERT OR IGNORE INTO dead_letter_rows (
                tenant_id, rejection_id, source_identity, row_index,
                reason_code, payload_json, received_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                tenant_id,
                rejection_id,
                page_identity,
                row_index,
                reason_code,
                raw_json,
                datetime.now(timezone.utc).isoformat(),
            ),
        )

    @staticmethod
    def _record_merge_decision(
        connection: sqlite3.Connection,
        *,
        tenant_id: str,
        member_id: str,
        decision_type: str,
        reason_code: str,
        snapshot_date: str | None = None,
        event_time: str | None = None,
        incoming_hash: str | None = None,
        compared_hash: str | None = None,
        selected_hash: str | None = None,
    ) -> None:
        decision = {
            "tenant_id": tenant_id,
            "member_id": member_id,
            "decision_type": decision_type,
            "snapshot_date": snapshot_date,
            "event_time": event_time,
            "incoming_hash": incoming_hash,
            "compared_hash": compared_hash,
            "selected_hash": selected_hash,
            "reason_code": reason_code,
        }
        decision_id = hashlib.sha256(
            json.dumps(decision, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        connection.execute(
            """
            INSERT OR IGNORE INTO merge_decisions (
                decision_id, tenant_id, member_id, decision_type, snapshot_date,
                event_time, incoming_hash, compared_hash, selected_hash,
                reason_code, decided_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                decision_id,
                tenant_id,
                member_id,
                decision_type,
                snapshot_date,
                event_time,
                incoming_hash,
                compared_hash,
                selected_hash,
                reason_code,
                datetime.now(timezone.utc).isoformat(),
            ),
        )

    @staticmethod
    def _latest_contact_event(
        connection: sqlite3.Connection, tenant_id: str, member_id: str
    ) -> sqlite3.Row | None:
        return connection.execute(
            """
            SELECT event_time, event_hash FROM (
                SELECT contact_at AS event_time, payload_hash AS event_hash
                FROM member_snapshots
                WHERE tenant_id = ? AND member_id = ? AND contact_at IS NOT NULL
                UNION ALL
                SELECT occurred_at AS event_time, outcome_id AS event_hash
                FROM member_outcomes
                WHERE tenant_id = ? AND member_id = ?
            )
            ORDER BY event_time DESC, event_hash DESC
            LIMIT 1
            """,
            (tenant_id, member_id, tenant_id, member_id),
        ).fetchone()

    def ingest_claims(self, tenant_id: str, document: Any) -> dict[str, int]:
        tenant_id = tenant_id.strip()
        if not tenant_id:
            raise ValueError("tenant_id must not be empty")
        rows = document.get("data") if isinstance(document, dict) else None
        rows = rows if isinstance(rows, list) else [document]
        rows_seen = rows_inserted = rows_rejected = 0
        changed_member_ids: set[str] = set()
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
                if cursor.rowcount:
                    changed_member_ids.add(member_id)

            self._refresh_worklist(connection, tenant_id, changed_member_ids)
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
            member = next(iter(self._members(tenant_id, [member_id], connection)), None)
            if member is None:
                raise LookupError("member not found")
            if (
                member["outreach_opt_out"] != "not_opted_out"
                or member["enrollment_status"] != "active"
            ):
                raise PermissionError("outreach suppressed by member status or opt-out")
            previous_contact = self._latest_contact_event(
                connection, tenant_id, member_id
            )
            cursor = connection.execute(
                """
                INSERT OR IGNORE INTO member_outcomes (
                    outcome_id, tenant_id, member_id, occurred_at, outcome
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (outcome_id, tenant_id, member_id, occurred_at, outcome),
            )
            if cursor.rowcount:
                contact_selected = (
                    previous_contact is None
                    or (occurred_at, outcome_id)
                    > (
                        previous_contact["event_time"],
                        previous_contact["event_hash"],
                    )
                )
                if previous_contact is None:
                    contact_reason = "first_contact_selected"
                elif occurred_at > previous_contact["event_time"]:
                    contact_reason = "incoming_newer_contact"
                elif occurred_at < previous_contact["event_time"]:
                    contact_reason = "existing_newer_contact"
                elif contact_selected:
                    contact_reason = "incoming_hash_tiebreak_won"
                else:
                    contact_reason = "existing_hash_tiebreak_won"
                self._record_merge_decision(
                    connection,
                    tenant_id=tenant_id,
                    member_id=member_id,
                    decision_type="contact_candidate_evaluated",
                    event_time=occurred_at,
                    incoming_hash=outcome_id,
                    compared_hash=(
                        previous_contact["event_hash"] if previous_contact else None
                    ),
                    selected_hash=(
                        outcome_id
                        if contact_selected
                        else previous_contact["event_hash"]
                    ),
                    reason_code=contact_reason,
                )
                self._refresh_worklist(connection, tenant_id, {member_id})
        inserted = cursor.rowcount == 1
        if inserted:
            logger.info("member_outcome_stored", extra={"rows_inserted": 1})
        return payload, inserted

    def _members(
        self,
        tenant_id: str,
        member_ids: Iterable[str] | None = None,
        connection: sqlite3.Connection | None = None,
    ) -> list[dict[str, Any]]:
        if connection is None:
            with self._connect() as connection:
                return self._members(tenant_id, member_ids, connection)

        selected_ids = sorted(set(member_ids)) if member_ids is not None else None
        if selected_ids == []:
            return []
        member_filter = ""
        parameters: list[Any] = [tenant_id]
        if selected_ids is not None:
            placeholders = ",".join("?" for _ in selected_ids)
            member_filter = f" AND member_id IN ({placeholders})"
            parameters.extend(selected_ids)

        rows = connection.execute(
            f"""
            SELECT member_id, snapshot_date, payload_hash, contact_at, record_json
            FROM member_snapshots
            WHERE tenant_id = ?{member_filter}
            ORDER BY member_id, snapshot_date DESC
            """,
            parameters,
        ).fetchall()

        grouped: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            grouped.setdefault(row["member_id"], []).append(row)

        results: list[dict[str, Any]] = []
        claims_rows = connection.execute(
            f"""
            SELECT member_id, code, service_date, received_date, note
            FROM member_claims
            WHERE tenant_id = ?{member_filter}
            ORDER BY member_id, received_date DESC, service_date DESC, code
            """,
            parameters,
        ).fetchall()
        claims_by_member: dict[str, list[dict[str, Any]]] = {}
        for row in claims_rows:
            claims_by_member.setdefault(row["member_id"], []).append(
                {
                    "code": row["code"],
                    "service_date": row["service_date"],
                    "received_date": row["received_date"],
                    "note": row["note"],
                }
            )
        outcomes_rows = connection.execute(
            f"""
            SELECT member_id, outcome_id, occurred_at, outcome
            FROM member_outcomes
            WHERE tenant_id = ?{member_filter}
            ORDER BY member_id, occurred_at DESC, outcome_id DESC
            """,
            parameters,
        ).fetchall()
        outcomes_by_member: dict[str, list[dict[str, Any]]] = {}
        for row in outcomes_rows:
            outcomes_by_member.setdefault(row["member_id"], []).append(dict(row))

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

    def _refresh_worklist(
        self,
        connection: sqlite3.Connection,
        tenant_id: str,
        member_ids: Iterable[str],
    ) -> None:
        selected_ids = sorted(set(member_ids))
        if not selected_ids:
            return
        for offset in range(0, len(selected_ids), 400):
            batch_ids = selected_ids[offset : offset + 400]
            members = {
                member["mbr_id"]: member
                for member in self._members(tenant_id, batch_ids, connection)
            }
            placeholders = ",".join("?" for _ in batch_ids)
            member_parameters = [tenant_id, *batch_ids]
            profile_rows = connection.execute(
                f"""
                SELECT member_id, snapshot_date, payload_hash
                FROM member_snapshots
                WHERE tenant_id = ? AND member_id IN ({placeholders})
                ORDER BY member_id, snapshot_date DESC
                """,
                member_parameters,
            ).fetchall()
            latest_profiles: dict[str, sqlite3.Row] = {}
            for row in profile_rows:
                latest_profiles.setdefault(row["member_id"], row)

            contact_rows = connection.execute(
                f"""
                SELECT member_id, contact_at AS event_time, payload_hash AS event_hash
                FROM member_snapshots
                WHERE tenant_id = ? AND member_id IN ({placeholders})
                  AND contact_at IS NOT NULL
                UNION ALL
                SELECT member_id, occurred_at AS event_time, outcome_id AS event_hash
                FROM member_outcomes
                WHERE tenant_id = ? AND member_id IN ({placeholders})
                ORDER BY member_id, event_time DESC, event_hash DESC
                """,
                [tenant_id, *batch_ids, tenant_id, *batch_ids],
            ).fetchall()
            latest_contacts: dict[str, sqlite3.Row] = {}
            tied_contacts: set[str] = set()
            for row in contact_rows:
                member_id = row["member_id"]
                selected = latest_contacts.setdefault(member_id, row)
                if (
                    row["event_time"] == selected["event_time"]
                    and row["event_hash"] != selected["event_hash"]
                ):
                    tied_contacts.add(member_id)
            for member_id in batch_ids:
                profile = latest_profiles.get(member_id)
                if profile is not None:
                    self._record_merge_decision(
                        connection,
                        tenant_id=tenant_id,
                        member_id=member_id,
                        decision_type="profile_snapshot_selected",
                        snapshot_date=profile["snapshot_date"],
                        selected_hash=profile["payload_hash"],
                        reason_code="newest_snapshot_date",
                    )
                contact = latest_contacts.get(member_id)
                if contact is not None:
                    self._record_merge_decision(
                        connection,
                        tenant_id=tenant_id,
                        member_id=member_id,
                        decision_type="contact_event_selected",
                        event_time=contact["event_time"],
                        selected_hash=contact["event_hash"],
                        reason_code=(
                            "newest_timestamp_hash_tiebreak"
                            if member_id in tied_contacts
                            else "newest_contact_timestamp"
                        ),
                    )
            for member_id in batch_ids:
                connection.execute(
                    """
                    DELETE FROM care_manager_worklist
                    WHERE tenant_id = ? AND member_id = ?
                    """,
                    (tenant_id, member_id),
                )
                member = members.get(member_id)
                if (
                    member is None
                    or member["outreach_opt_out"] != "not_opted_out"
                    or member["enrollment_status"] != "active"
                    or not member["care_manager"]
                ):
                    continue
                connection.execute(
                    """
                    INSERT INTO care_manager_worklist (
                        tenant_id, care_manager, member_id, risk_priority, gap_count,
                        last_contact_at, member_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        tenant_id,
                        member["care_manager"],
                        member_id,
                        member["risk_tier"] or 0,
                        len(member["open_gaps"]),
                        member["last_contact_at"],
                        json.dumps(
                            self._redact_phone(member),
                            sort_keys=True,
                            separators=(",", ":"),
                        ),
                    ),
                )

    @staticmethod
    def _redact_phone(member: dict[str, Any]) -> dict[str, Any]:
        if (
            member["outreach_opt_out"] != "not_opted_out"
            or member["enrollment_status"] != "active"
        ):
            return {**member, "phone": None}
        return member

    def get_member(self, tenant_id: str, member_id: str) -> dict[str, Any] | None:
        member = next(iter(self._members(tenant_id, [member_id])), None)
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

    def quillon_sms_export(self, tenant_id: str) -> list[dict[str, str]]:
        exported: list[dict[str, str]] = []
        for member in self._members(tenant_id):
            if (
                member["outreach_opt_out"] != "not_opted_out"
                or member["enrollment_status"] not in {"active", "pending"}
            ):
                continue
            phone = member["phone"]
            if not isinstance(phone, str) or PHONE_PATTERN.fullmatch(phone) is None:
                continue
            digits = "".join(character for character in phone if character.isdigit())
            if len(digits) != 10 or not digits.isascii() or not digits.strip("0"):
                continue
            exported.append(
                {
                    "phone_e164": f"+1{digits}",
                    "preferred_language": member["preferred_language"] or "",
                }
            )
        return exported

    def worklist(self, tenant_id: str, care_manager: str) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                """
                SELECT member_json
                FROM care_manager_worklist
                WHERE tenant_id = ? AND care_manager = ?
                ORDER BY risk_priority DESC, gap_count DESC, last_contact_at, member_id
                """,
                (tenant_id, care_manager),
            ).fetchall()
        return [json.loads(row["member_json"]) for row in rows]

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

    def metrics(self) -> dict[str, int]:
        with self._connect() as connection:
            batch_metrics = connection.execute(
                """
                SELECT
                    COUNT(*) AS batches,
                    COALESCE(SUM(rows_seen), 0) AS rows_seen,
                    COALESCE(SUM(rows_inserted), 0) AS rows_inserted,
                    COALESCE(SUM(rows_rejected), 0) AS rows_rejected,
                    COALESCE(SUM(quality_issues), 0) AS quality_issues
                FROM ingest_batches
                """
            ).fetchone()
            counts = {
                "member_snapshots": connection.execute(
                    "SELECT COUNT(*) FROM member_snapshots"
                ).fetchone()[0],
                "members": connection.execute(
                    """
                    SELECT COUNT(*) FROM (
                        SELECT tenant_id, member_id
                        FROM member_snapshots GROUP BY tenant_id, member_id
                    )
                    """
                ).fetchone()[0],
                "claims": connection.execute(
                    "SELECT COUNT(*) FROM member_claims"
                ).fetchone()[0],
                "outcomes": connection.execute(
                    "SELECT COUNT(*) FROM member_outcomes"
                ).fetchone()[0],
                "worklist_members": connection.execute(
                    "SELECT COUNT(*) FROM care_manager_worklist"
                ).fetchone()[0],
                "dead_letter_rows": connection.execute(
                    "SELECT COUNT(*) FROM dead_letter_rows"
                ).fetchone()[0],
                "merge_decisions": connection.execute(
                    "SELECT COUNT(*) FROM merge_decisions"
                ).fetchone()[0],
            }
        return {
            "ingest_batches_total": batch_metrics["batches"],
            "rows_seen_total": batch_metrics["rows_seen"],
            "rows_inserted_total": batch_metrics["rows_inserted"],
            "rows_rejected_total": batch_metrics["rows_rejected"],
            "quality_issues_total": batch_metrics["quality_issues"],
            **counts,
        }
