import csv
import json
import logging
from io import StringIO
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from fastapi.testclient import TestClient

from ingest_and_merge.main import create_app
from ingest_and_merge.source import (
    MemberApiClient,
    RecentClaimsClient,
    SourceApiError,
)
from ingest_and_merge.source_ingest import ingest_from_api, ingest_recent_claims
from ingest_and_merge.store import MemberStore
from ingest_and_merge.utils import SafeJsonFormatter


TEST_TENANT_API_KEYS = {
    "tenant-demo": "tenant-demo-test-key-" + "d" * 32,
    "tenant-a": "tenant-a-test-key-" + "a" * 32,
    "tenant-b": "tenant-b-test-key-" + "b" * 32,
    "tenant-c": "tenant-c-test-key-" + "c" * 32,
    "tenant-private": "tenant-private-test-key-" + "p" * 32,
}
TEST_ADMIN_API_KEY = "admin-test-key-" + "m" * 32


def api_headers(tenant_id: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {TEST_TENANT_API_KEYS[tenant_id]}"}


def authenticated_client(
    store: MemberStore, tenant_id: str = "tenant-a"
) -> TestClient:
    app = create_app(
        store,
        tenant_api_keys=TEST_TENANT_API_KEYS,
        admin_api_key=TEST_ADMIN_API_KEY,
    )
    return TestClient(app, headers=api_headers(tenant_id))


def member(
    mbr_id: str,
    *,
    manager: str = "CM-A",
    risk: int = 2,
    gaps: list[str] | None = None,
    opt_out: Any = "N",
    status: str = "active",
    phone: str | None = None,
    contact_at: str | None = None,
    contact_outcome: str | None = None,
    language: str | None = "ht",
) -> dict[str, Any]:
    return {
        "mbr_id": mbr_id,
        "first_name": None,
        "last_name": None,
        "sex": None,
        "birth_year": None,
        "preferred_language": language,
        "phone": phone,
        "care_manager": manager,
        "risk_tier": risk,
        "open_gaps": gaps or [],
        "last_contact_at": contact_at,
        "last_contact_outcome": contact_outcome,
        "outreach_opt_out": opt_out,
        "enrollment_status": status,
    }


def write_page(
    path: Path,
    rows: list[dict[str, Any]],
    *,
    snapshot_date: str = "2026-12-09",
    page: int = 1,
    page_size: int | None = None,
    total_pages: int = 1,
    next_page: int | None = None,
) -> Path:
    document = {
        "snapshot_date": snapshot_date,
        "page": page,
        "page_size": page_size if page_size is not None else len(rows),
        "total_pages": total_pages,
        "next_page": next_page,
        "data": rows,
    }
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def api_page(
    rows: list[dict[str, Any]],
    *,
    page: int,
    total_pages: int,
    next_page: int | str | None,
    snapshot_date: str = "2026-12-09",
) -> dict[str, Any]:
    return {
        "snapshot_date": snapshot_date,
        "page": page,
        "page_size": 50,
        "total_pages": total_pages,
        "next_page": next_page,
        "data": rows,
    }


def test_health_and_readiness(tmp_path: Path) -> None:
    client = authenticated_client(MemberStore(tmp_path / "members.sqlite3"))

    assert client.get("/healthz").json() == {"status": "ok"}
    assert client.get("/readyz").json() == {"status": "ready"}


def test_metrics_are_aggregate_only_and_expose_ingest_counts(tmp_path: Path) -> None:
    store = MemberStore(tmp_path / "members.sqlite3")
    store.ingest_pages(
        "tenant-private",
        [api_page([member("SYN-M-447152")], page=1, total_pages=1, next_page=None)],
    )
    client = authenticated_client(store)

    response = client.get(
        "/metrics", headers={"Authorization": f"Bearer {TEST_ADMIN_API_KEY}"}
    )

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    assert "ingest_and_merge_rows_inserted_total 1" in response.text
    assert "ingest_and_merge_members 1" in response.text
    assert "tenant-private" not in response.text
    assert "SYN-M-447152" not in response.text


def test_supplied_synthetic_export_fixtures_seed_and_serve_records(
    tmp_path: Path,
) -> None:
    fixtures = Path(__file__).parent.parent / "examples" / "synthetic"
    metadata = json.loads((fixtures / "metadata.json").read_text(encoding="utf-8"))
    member_pages = [
        fixtures / f"members_page_{page}.json" for page in (1, 2, 3)
    ]
    page_documents = [
        json.loads(path.read_text(encoding="utf-8")) for path in member_pages
    ]
    claims_document = json.loads(
        (fixtures / "recent_claims.json").read_text(encoding="utf-8")
    )
    store = MemberStore(tmp_path / "members.sqlite3")

    member_result = store.ingest_files("tenant-demo", member_pages)
    claim_result = store.ingest_claims("tenant-demo", claims_document)
    client = authenticated_client(store, "tenant-demo")
    member_response = client.post(
        "/v1/tenants/tenant-demo/members/lookup",
        json={"mbr_id": "SYN-M-165703"},
    )
    phone_response = client.post(
        "/v1/tenants/tenant-demo/members/lookup",
        json={"mbr_id": "SYN-M-447152"},
    )
    worklist_response = client.post(
        "/v1/tenants/tenant-demo/worklists/care-manager",
        json={"care_manager": "Alvarez R."},
    )

    expected_members = sum(len(page["data"]) for page in page_documents)
    expected_claims = len(claims_document["data"])
    assert metadata["pagination"]["page_size"] == 50
    assert member_result["rows_inserted"] == expected_members == 112
    assert member_result["rows_rejected"] == 0
    assert member_result["quality_issues"] == 6
    assert claim_result["rows_inserted"] == expected_claims == 4
    assert claim_result["rows_rejected"] == 0
    assert member_response.status_code == 200
    assert [claim["code"] for claim in member_response.json()["recent_claims"]] == [
        "AWV"
    ]
    assert phone_response.json()["phone"] == "(909) 555-0107"
    assert "invalid_phone" not in phone_response.json()["quality_issues"]
    assert "SYN-M-165703" in {
        row["mbr_id"] for row in worklist_response.json()
    }


def test_static_bearer_keys_are_tenant_bound_and_metrics_are_admin_only(
    tmp_path: Path,
) -> None:
    store = MemberStore(tmp_path / "members.sqlite3")
    app = create_app(
        store,
        tenant_api_keys={
            "tenant-a": TEST_TENANT_API_KEYS["tenant-a"],
            "tenant-b": TEST_TENANT_API_KEYS["tenant-b"],
        },
        admin_api_key=TEST_ADMIN_API_KEY,
    )
    client = TestClient(app)
    tenant_a_client = TestClient(app, headers=api_headers("tenant-a"))
    tenant_b_client = TestClient(app, headers=api_headers("tenant-b"))
    admin_client = TestClient(
        app, headers={"Authorization": f"Bearer {TEST_ADMIN_API_KEY}"}
    )

    assert client.get("/v1/tenants/tenant-a/admin/status").status_code == 401
    assert tenant_a_client.get("/v1/tenants/tenant-a/admin/status").status_code == 200
    assert tenant_a_client.get("/v1/tenants/tenant-b/admin/status").status_code == 401
    assert tenant_b_client.get("/v1/tenants/tenant-b/admin/status").status_code == 200
    assert tenant_a_client.get("/metrics").status_code == 401
    assert admin_client.get("/metrics").status_code == 200
    assert admin_client.get("/v1/tenants/tenant-a/admin/status").status_code == 401
    assert client.get("/healthz").status_code == 200
    assert client.get("/readyz").status_code == 200


def test_tenant_api_routes_fail_closed_without_key_configuration(
    tmp_path: Path,
) -> None:
    app = create_app(
        MemberStore(tmp_path / "members.sqlite3"),
        tenant_api_keys={},
        admin_api_key=TEST_ADMIN_API_KEY,
    )
    client = TestClient(app)

    response = client.get("/v1/tenants/tenant-a/admin/status")

    assert response.status_code == 503


def test_api_keys_load_from_environment(
    tmp_path: Path, monkeypatch: Any
) -> None:
    tenant_key = TEST_TENANT_API_KEYS["tenant-a"]
    monkeypatch.setenv("TENANT_API_KEYS", json.dumps({"tenant-a": tenant_key}))
    monkeypatch.setenv("ADMIN_API_KEY", TEST_ADMIN_API_KEY)
    client = TestClient(create_app(MemberStore(tmp_path / "members.sqlite3")))

    assert client.get(
        "/v1/tenants/tenant-a/admin/status",
        headers={"Authorization": f"Bearer {tenant_key}"},
    ).status_code == 200
    assert client.get(
        "/metrics",
        headers={"Authorization": f"Bearer {TEST_ADMIN_API_KEY}"},
    ).status_code == 200


def test_rejected_rows_are_quarantined_and_merge_decisions_audited(
    tmp_path: Path, capsys: Any
) -> None:
    store = MemberStore(tmp_path / "members.sqlite3")
    first_page = api_page(
        [
            member(
                "SYN-M-447152",
                phone="5550100123",
                contact_at="2026-12-10T12:00:00Z",
                contact_outcome="synthetic-call",
            )
        ],
        page=1,
        total_pages=1,
        next_page=None,
    )
    store.ingest_pages("tenant-a", [first_page])
    store.ingest_pages("tenant-a", [first_page])
    store.ingest_pages("tenant-a", [first_page])
    conflicting_page = api_page(
        [member("SYN-M-447152", risk=4, phone="5550100123")],
        page=1,
        total_pages=1,
        next_page=None,
    )
    store.ingest_pages("tenant-a", [conflicting_page])
    malformed_page = api_page(
        [{"mbr_id": "", "first_name": "Synthetic"}],
        page=1,
        total_pages=1,
        next_page=None,
    )
    store.ingest_pages("tenant-a", [malformed_page])
    store.ingest_pages("tenant-a", [malformed_page])
    captured = capsys.readouterr()

    with store._connect() as connection:
        dead_letters = connection.execute(
            """
            SELECT tenant_id, reason_code, payload_json
            FROM dead_letter_rows ORDER BY reason_code, rejection_id
            """
        ).fetchall()
        decisions = connection.execute(
            """
            SELECT decision_type, reason_code, incoming_hash, compared_hash, selected_hash
            FROM merge_decisions WHERE tenant_id = ?
            """,
            ("tenant-a",),
        ).fetchall()
    duplicate_decisions = [
        row for row in decisions if row["decision_type"] == "duplicate_snapshot_ignored"
    ]
    decision_types = {row["decision_type"] for row in decisions}
    decision_reasons = {row["reason_code"] for row in decisions}

    assert len(dead_letters) == 3
    assert {row["tenant_id"] for row in dead_letters} == {"tenant-a"}
    assert {row["reason_code"] for row in dead_letters} == {
        "same_snapshot_conflict",
        "missing_required_mbr_id",
    }
    assert any("SYN-M-447152" in row["payload_json"] for row in dead_letters)
    assert {
        "snapshot_accepted",
        "profile_candidate_evaluated",
        "contact_candidate_evaluated",
        "duplicate_snapshot_ignored",
        "snapshot_conflict",
    } <= decision_types
    assert {
        "first_payload_for_snapshot_date",
        "first_snapshot_selected",
        "first_contact_selected",
        "identical_snapshot_payload",
        "same_date_payload_conflict",
    } <= decision_reasons
    assert len(duplicate_decisions) == 1
    assert all(
        row["incoming_hash"] is None or len(row["incoming_hash"]) == 64
        for row in decisions
    )
    assert all(
        row["compared_hash"] is None or len(row["compared_hash"]) == 64
        for row in decisions
    )
    assert all(
        row["selected_hash"] is None or len(row["selected_hash"]) == 64
        for row in decisions
    )
    assert "SYN-M-447152" not in captured.out + captured.err
    assert "5550100123" not in captured.out + captured.err
    assert "Synthetic" not in captured.out + captured.err


def test_member_search_worklist_and_status_api_are_tenant_scoped(tmp_path: Path) -> None:
    store = MemberStore(tmp_path / "members.sqlite3")
    page = write_page(
        tmp_path / "api-page.json",
        [
            member("SYN-M-447152", manager="CM-A", risk=4, gaps=["GSD"]),
            member("SYN-M-221211", manager="CM-B", risk=3, opt_out="Y"),
        ],
        page=1,
        total_pages=3,
        next_page=2,
    )
    store.ingest_files("tenant-a", [page])
    client = authenticated_client(store)

    looked_up = client.post(
        "/v1/tenants/tenant-a/members/lookup", json={"mbr_id": "SYN-M-447152"}
    )
    search = client.post(
        "/v1/tenants/tenant-a/members/search",
        json={"care_manager": "CM-A", "limit": 100, "offset": 0},
    )
    worklist = client.post(
        "/v1/tenants/tenant-a/worklists/care-manager", json={"care_manager": "CM-A"}
    )
    missing = client.post(
        "/v1/tenants/tenant-b/members/lookup",
        json={"mbr_id": "SYN-M-447152"},
        headers=api_headers("tenant-b"),
    )
    status = client.get("/v1/tenants/tenant-a/admin/status")

    assert looked_up.status_code == 200
    assert looked_up.json()["mbr_id"] == "SYN-M-447152"
    assert "SYN-M-447152" not in str(looked_up.request.url)
    assert "CM-A" not in str(search.request.url)
    assert "CM-A" not in str(worklist.request.url)
    assert [row["mbr_id"] for row in search.json()["items"]] == ["SYN-M-447152"]
    assert [row["mbr_id"] for row in worklist.json()] == ["SYN-M-447152"]
    assert missing.status_code == 404
    assert status.json()["records_loaded"] == 2
    assert (
        client.get(
            "/v1/tenants/tenant-b/admin/status",
            headers=api_headers("tenant-b"),
        ).json()["records_loaded"]
        == 0
    )
    assert "first_name" not in status.json()


def test_sms_export_is_minimal_consent_and_status_gated(
    tmp_path: Path, monkeypatch: Any
) -> None:
    store = MemberStore(tmp_path / "members.sqlite3")
    page = write_page(
        tmp_path / "sms-export.json",
        [
            member("SYN-M-100001", phone="(909) 555-0101", language=None),
            member(
                "SYN-M-100002",
                phone="5550100102",
                status="pending",
                language="Spanish",
            ),
            member("SYN-M-100003", phone="5550100103", status="deceased"),
            member("SYN-M-100004", phone="5550100104", opt_out="y"),
            member("SYN-M-100005", phone="5550100105", opt_out=""),
            member("SYN-M-100006", phone="123"),
            member("SYN-M-100007", phone=None),
            member("SYN-M-100008", phone="5550100108", status="unknown"),
            member("SYN-M-100009", phone="5550100109", opt_out="yes"),
        ],
    )
    store.ingest_files("tenant-a", [page])
    assert (
        store.get_member("tenant-a", "SYN-M-100004")["outreach_opt_out"]
        == "opted_out"
    )
    assert (
        store.get_member("tenant-a", "SYN-M-100009")["outreach_opt_out"]
        == "opted_out"
    )
    client = authenticated_client(store)
    audit_events: list[tuple[str, dict[str, int]]] = []

    def record_audit(event: str, *, extra: dict[str, int]) -> None:
        audit_events.append((event, extra))

    monkeypatch.setattr(
        "ingest_and_merge.routers.exports.logger.info",
        record_audit,
    )

    response = client.get("/v1/tenants/tenant-a/exports/sms.csv")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/csv")
    assert response.headers["content-disposition"] == (
        'attachment; filename="sms-export.csv"'
    )
    parsed = list(csv.DictReader(StringIO(response.text)))
    assert list(parsed[0]) == ["phone_e164", "preferred_language"]
    assert parsed == [
        {"phone_e164": "+19095550101", "preferred_language": ""},
        {"phone_e164": "+15550100102", "preferred_language": "Spanish"},
    ]
    assert all(
        value not in response.text
        for value in ("SYN-M-", "first_name", "care_manager", "recent_claims")
    )
    assert audit_events == [("sms_export_completed", {"rows_exported": 2})]


def test_sms_export_requires_matching_tenant_key(tmp_path: Path) -> None:
    app = create_app(
        MemberStore(tmp_path / "members.sqlite3"),
        tenant_api_keys={
            "tenant-a": TEST_TENANT_API_KEYS["tenant-a"],
            "tenant-b": TEST_TENANT_API_KEYS["tenant-b"],
        },
        admin_api_key=TEST_ADMIN_API_KEY,
    )
    client = TestClient(app)
    tenant_a_client = TestClient(app, headers=api_headers("tenant-a"))

    assert client.get("/v1/tenants/tenant-a/exports/sms.csv").status_code == 401
    assert (
        tenant_a_client.get("/v1/tenants/tenant-b/exports/sms.csv").status_code
        == 401
    )


def test_recent_claims_are_tenant_scoped_idempotent_and_code_agnostic(tmp_path: Path) -> None:
    store = MemberStore(tmp_path / "members.sqlite3")
    members_page = write_page(
        tmp_path / "member-page.json",
        [
            member("SYN-M-221211", opt_out="yes", phone="5550100"),
            member("SYN-M-664661"),
        ],
    )
    store.ingest_files("tenant-a", [members_page])
    store.ingest_files("tenant-b", [members_page])
    store.ingest_files("tenant-c", [members_page])
    document = {
        "data": [
            {
                "mbr_id": "SYN-M-165703",
                "code": "AWV",
                "service_date": "2026-12-01",
                "received_date": "2026-12-02",
                "note": None,
            },
            {
                "mbr_id": "SYN-M-194263",
                "code": "AWV",
                "service_date": "2026-12-03",
                "received_date": "2026-12-04",
                "note": None,
            },
            {
                "mbr_id": "SYN-M-221211",
                "code": "FLU",
                "service_date": "2026-12-05",
                "received_date": "2026-12-06",
                "note": None,
            },
            {
                "mbr_id": "SYN-M-664661",
                "code": "FLU",
                "service_date": "2026-12-07",
                "received_date": "2026-12-08",
                "note": None,
            },
        ]
    }

    def transport(url: str, headers: dict[str, str], timeout: float) -> bytes:
        assert urlsplit(url).path == "/configured/recent-claims"
        assert "page" not in parse_qs(urlsplit(url).query)
        return json.dumps(document).encode()

    client = RecentClaimsClient(
        "https://source.invalid",
        "/configured/recent-claims",
        transport=transport,
        min_request_interval=0,
    )
    first = ingest_recent_claims(store, "tenant-a", client)
    second = ingest_recent_claims(store, "tenant-a", client)
    tenant_b_claims = store.ingest_claims("tenant-b", document)
    app_client = authenticated_client(store)

    response = app_client.post(
        "/v1/tenants/tenant-a/members/lookup", json={"mbr_id": "SYN-M-221211"}
    )
    other_tenant = app_client.post(
        "/v1/tenants/tenant-b/members/lookup",
        json={"mbr_id": "SYN-M-221211"},
        headers=api_headers("tenant-b"),
    )
    unclaimed_tenant = app_client.post(
        "/v1/tenants/tenant-c/members/lookup",
        json={"mbr_id": "SYN-M-221211"},
        headers=api_headers("tenant-c"),
    )

    assert first["rows_inserted"] == 4
    assert second["rows_inserted"] == 0
    assert tenant_b_claims["rows_inserted"] == 4
    assert response.json()["recent_claims"][0]["code"] == "FLU"
    assert response.json()["phone"] is None
    assert other_tenant.json()["recent_claims"][0]["code"] == "FLU"
    assert unclaimed_tenant.json()["recent_claims"] == []
    tenant_a_worklist = app_client.post(
        "/v1/tenants/tenant-a/worklists/care-manager",
        json={"care_manager": "CM-A"},
    ).json()
    assert next(
        row for row in tenant_a_worklist if row["mbr_id"] == "SYN-M-664661"
    )["recent_claims"][0]["code"] == "FLU"
    assert store.status("tenant-a")["claims_loaded"] == 4
    assert store.status("tenant-b")["claims_loaded"] == 4
    assert store.status("tenant-c")["claims_loaded"] == 0


def test_local_outcomes_are_idempotent_tenant_scoped_and_consent_gated(
    tmp_path: Path,
) -> None:
    store = MemberStore(tmp_path / "members.sqlite3")
    page = write_page(
        tmp_path / "outcome-members.json",
        [
            member("SYN-M-447152", risk=4),
            member("SYN-M-830434", opt_out="TRUE"),
            member("SYN-M-810193", opt_out=""),
        ],
    )
    store.ingest_files("tenant-a", [page])
    store.ingest_files("tenant-b", [page])
    client = authenticated_client(store)
    payload = {
        "mbr_id": "SYN-M-447152",
        "last_contact_at": "2026-12-10T12:00:00-05:00",
        "last_contact_outcome": "synthetic-contact-result",
    }

    created = client.post("/v1/tenants/tenant-a/outcomes", json=payload)
    repeated = client.post("/v1/tenants/tenant-a/outcomes", json=payload)
    same_member_other_tenant = client.post(
        "/v1/tenants/tenant-b/members/lookup",
        json={"mbr_id": "SYN-M-447152"},
        headers=api_headers("tenant-b"),
    )
    opted_out = client.post(
        "/v1/tenants/tenant-a/outcomes",
        json={**payload, "mbr_id": "SYN-M-830434"},
    )
    unknown_opt_out = client.post(
        "/v1/tenants/tenant-a/outcomes",
        json={**payload, "mbr_id": "SYN-M-810193"},
    )
    missing_member = client.post(
        "/v1/tenants/tenant-b/outcomes",
        json={**payload, "mbr_id": "SYN-M-999999"},
        headers=api_headers("tenant-b"),
    )

    assert created.status_code == 201
    assert created.json()["inserted"] is True
    assert payload["mbr_id"] not in str(created.request.url)
    assert repeated.status_code == 200
    assert repeated.json()["inserted"] is False
    assert same_member_other_tenant.json()["last_contact_outcome"] is None
    assert opted_out.status_code == 409
    assert unknown_opt_out.status_code == 409
    assert missing_member.status_code == 404
    assert client.post(
        "/v1/tenants/tenant-a/members/lookup",
        json={"mbr_id": "SYN-M-447152"},
    ).json()["last_contact_at"] == "2026-12-10T17:00:00Z"
    refreshed_worklist = client.post(
        "/v1/tenants/tenant-a/worklists/care-manager",
        json={"care_manager": "CM-A"},
    ).json()
    assert refreshed_worklist[0]["last_contact_outcome"] == "synthetic-contact-result"
    assert store.status("tenant-a")["outcomes_loaded"] == 1
    assert store.status("tenant-b")["outcomes_loaded"] == 0


def test_ingestion_is_idempotent_and_status_tracks_unique_rows(tmp_path: Path) -> None:
    store = MemberStore(tmp_path / "members.sqlite3")
    tenant_a_page = write_page(
        tmp_path / "page1.json", [member("SYN-M-447152", risk=2)]
    )
    tenant_b_page = write_page(
        tmp_path / "tenant-b-page.json", [member("SYN-M-447152", risk=4)]
    )

    first = store.ingest_files("tenant-a", [tenant_a_page])
    second = store.ingest_files("tenant-a", [tenant_a_page])
    isolated_tenant = store.ingest_files("tenant-b", [tenant_b_page])

    assert first["rows_inserted"] == 1
    assert second["rows_inserted"] == 0
    assert isolated_tenant["rows_inserted"] == 1
    assert store.get_member("tenant-a", "SYN-M-447152")["risk_tier"] == 2
    assert store.get_member("tenant-b", "SYN-M-447152")["risk_tier"] == 4
    assert store.status("tenant-a")["records_loaded"] == 1
    assert store.status("tenant-a")["members_loaded"] == 1
    assert store.status("tenant-a")["rejected_rows"] == 0
    assert store.status("tenant-b")["records_loaded"] == 1


def test_tenant_isolation_and_latest_snapshot_vs_contact_event(tmp_path: Path) -> None:
    store = MemberStore(tmp_path / "members.sqlite3")
    older = write_page(
        tmp_path / "older.json",
        [
            member(
                "SYN-M-221211",
                manager="CM-OLD",
                contact_at="2026-12-15T10:00:00-05:00",
                contact_outcome=None,
                opt_out="yes",
                phone="5550100",
            )
        ],
        snapshot_date="2026-12-09",
    )
    newer = write_page(
        tmp_path / "newer.json",
        [
            member(
                "SYN-M-221211",
                manager="CM-NEW",
                contact_at="2026-12-08T10:00:00-05:00",
                contact_outcome=None,
                opt_out="yes",
                phone="5550100",
            )
        ],
        snapshot_date="2026-12-10",
    )
    store.ingest_files("tenant-a", [newer])
    store.ingest_files("tenant-a", [older])

    result = store.get_member("tenant-a", "SYN-M-221211")
    with store._connect() as connection:
        audit_reasons = {
            (row["decision_type"], row["reason_code"])
            for row in connection.execute(
                """
                SELECT decision_type, reason_code
                FROM merge_decisions WHERE tenant_id = ?
                """,
                ("tenant-a",),
            )
        }
    assert result is not None
    assert result["care_manager"] == "CM-NEW"
    assert result["last_contact_at"] == "2026-12-15T15:00:00.000000+00:00"
    assert result["last_contact_outcome"] is None
    assert result["phone"] is None
    assert result["quality_issues"] == ["contact_after_snapshot_date", "invalid_phone"]
    assert store.get_member("tenant-b", "SYN-M-221211") is None
    assert ("profile_candidate_evaluated", "existing_newer_snapshot") in audit_reasons
    assert ("contact_candidate_evaluated", "incoming_newer_contact") in audit_reasons


def test_worklist_suppresses_unknown_opt_out_and_non_active_members(tmp_path: Path) -> None:
    store = MemberStore(tmp_path / "members.sqlite3")
    page = write_page(
        tmp_path / "worklist.json",
        [
            member("SYN-M-447152", risk=4, gaps=["GSD", "EED"], opt_out="N"),
            member("SYN-M-830434", risk=4, gaps=["GSD"], opt_out="TRUE"),
            member("SYN-M-221211", risk=3, gaps=["EED"], opt_out="Y", phone="5550100"),
            member("SYN-M-810193", risk=4, gaps=["GSD"], opt_out="", contact_at="2026-12-15T10:00:00Z"),
            member("SYN-M-149868", risk=4, gaps=["GSD"], opt_out="0", status="deceased"),
            member("SYN-M-165703", risk=3, gaps=["GSD"], opt_out="no", contact_at="2026-12-01T10:00:00Z"),
            member("SYN-M-194263", risk=3, gaps=["GSD"], opt_out=0, contact_at="2026-12-02T10:00:00Z"),
        ],
    )
    store.ingest_files("tenant-a", [page])

    worklist = store.worklist("tenant-a", "CM-A")
    with store._connect() as connection:
        materialized_count = connection.execute(
            "SELECT COUNT(*) FROM care_manager_worklist WHERE tenant_id = ?",
            ("tenant-a",),
        ).fetchone()[0]
    assert [row["mbr_id"] for row in worklist] == [
        "SYN-M-447152",
        "SYN-M-165703",
        "SYN-M-194263",
    ]
    assert materialized_count == 3
    assert store.get_member("tenant-a", "SYN-M-830434")["phone"] is None
    assert store.get_member("tenant-a", "SYN-M-810193")["outreach_opt_out"] == "unknown"


def test_worklist_uses_risk_gap_count_oldest_contact_then_member_id(tmp_path: Path) -> None:
    store = MemberStore(tmp_path / "members.sqlite3")
    page = write_page(
        tmp_path / "ordered.json",
        [
            member("SYN-M-165703", risk=4, gaps=["GSD"], contact_at="2026-11-01T00:00:00Z"),
            member("SYN-M-194263", risk=4, gaps=["GSD", "EED"], contact_at="2026-12-01T00:00:00Z"),
            member("SYN-M-447152", risk=4, gaps=["GSD", "EED"], contact_at=None),
        ],
    )
    store.ingest_files("tenant-a", [page])

    assert [row["mbr_id"] for row in store.worklist("tenant-a", "CM-A")] == [
        "SYN-M-447152",
        "SYN-M-194263",
        "SYN-M-165703",
    ]


def test_same_date_conflicts_are_rejected_independent_of_arrival_order(tmp_path: Path) -> None:
    first_row = member("SYN-M-221211", manager="CM-A", risk=1)
    conflicting_row = member("SYN-M-221211", manager="CM-Z", risk=4)
    first_store = MemberStore(tmp_path / "first.sqlite3")
    second_store = MemberStore(tmp_path / "second.sqlite3")
    forward_first = write_page(
        tmp_path / "forward-first.json", [first_row], snapshot_date="2026-12-09"
    )
    forward_conflict = write_page(
        tmp_path / "forward-conflict.json", [conflicting_row], snapshot_date="2026-12-09"
    )
    reverse_first = write_page(
        tmp_path / "reverse-first.json", [conflicting_row], snapshot_date="2026-12-09"
    )
    reverse_conflict = write_page(
        tmp_path / "reverse-conflict.json", [first_row], snapshot_date="2026-12-09"
    )

    first_store.ingest_files("tenant-a", [forward_first])
    forward_result = first_store.ingest_files("tenant-a", [forward_conflict])
    second_store.ingest_files("tenant-a", [reverse_first])
    reverse_result = second_store.ingest_files("tenant-a", [reverse_conflict])

    assert forward_result["rows_rejected"] == reverse_result["rows_rejected"] == 1
    assert first_store.get_member("tenant-a", "SYN-M-221211") is None
    assert second_store.get_member("tenant-a", "SYN-M-221211") is None
    assert first_store.status("tenant-a")["records_loaded"] == 0
    assert second_store.status("tenant-a")["records_loaded"] == 0
    assert first_store.status("tenant-a")["rejected_rows"] == 2
    assert second_store.status("tenant-a")["rejected_rows"] == 2


def test_phone_quality_flags_and_bad_rows_are_reported_without_phi_logs(
    tmp_path: Path, capsys: Any
) -> None:
    store = MemberStore(tmp_path / "members.sqlite3")
    valid_bad_phone = member("SYN-M-200454", phone="N/A", language="ht")
    valid_language = member("SYN-M-149868", language="zh", status="deceased")
    malformed = member("SYN-M-830434", phone="5550100", language="zh")
    malformed["risk_tier"] = 9
    page = write_page(tmp_path / "quality.json", [valid_bad_phone, valid_language, malformed])

    result = store.ingest_files("tenant-a", [page])
    repeated = store.ingest_files("tenant-a", [page])
    captured = capsys.readouterr()

    assert result["rows_inserted"] == 3
    assert result["rows_rejected"] == 0
    assert repeated["rows_inserted"] == 0
    assert repeated["rows_rejected"] == 0
    assert store.status("tenant-a")["rejected_rows"] == 0
    record = store.get_member("tenant-a", "SYN-M-200454")
    assert record is not None
    assert record["phone"] is None
    assert record["preferred_language"] == "ht"
    assert record["quality_issues"] == ["invalid_phone"]
    chinese_language = store.get_member("tenant-a", "SYN-M-149868")
    assert chinese_language is not None
    assert chinese_language["preferred_language"] == "zh"
    invalid_risk = store.get_member("tenant-a", "SYN-M-830434")
    assert invalid_risk is not None
    assert invalid_risk["risk_tier"] is None
    assert invalid_risk["quality_issues"] == ["invalid_phone", "invalid_risk_tier"]
    assert "Member" not in captured.err
    assert "SYN-M-200454" not in captured.err
    assert "tenant-a" not in captured.err


def test_phone_requires_ten_nonzero_digits_and_flags_worklist_entries(
    tmp_path: Path,
) -> None:
    store = MemberStore(tmp_path / "members.sqlite3")
    page = write_page(
        tmp_path / "phone-quality.json",
        [
            member("SYN-M-200454", phone="(909) 555-0107"),
            member("SYN-M-149868", phone="000-000-0000"),
            member("SYN-M-830434", phone="55501001234"),
        ],
    )

    store.ingest_files("tenant-a", [page])
    worklist = {row["mbr_id"]: row for row in store.worklist("tenant-a", "CM-A")}

    assert worklist["SYN-M-200454"]["phone"] == "(909) 555-0107"
    for member_id in ("SYN-M-149868", "SYN-M-830434"):
        assert worklist[member_id]["phone"] is None
        assert worklist[member_id]["quality_issues"] == ["invalid_phone"]


def test_safe_log_formatter_drops_message_arguments_and_unapproved_fields() -> None:
    record = logging.LogRecord(
        "ingest_and_merge",
        logging.ERROR,
        __file__,
        1,
        "failed for member %s",
        ("SYN-M-447152",),
        None,
    )
    record.tenant_id = "synthetic-tenant"
    record.phone = "5550100"
    record.rows_seen = 3
    record.rows_exported = 2

    formatted = SafeJsonFormatter().format(record)

    assert "SYN-M-447152" not in formatted
    assert "synthetic-tenant" not in formatted
    assert "5550100" not in formatted
    assert '"event":"service_event"' in formatted
    assert '"rows_seen":3' in formatted
    assert '"rows_exported":2' in formatted

    audit_record = logging.LogRecord(
        "ingest_and_merge",
        logging.INFO,
        __file__,
        1,
        "sms_export_completed",
        (),
        None,
    )
    audit_record.rows_exported = 2
    audit_record.tenant_id = "synthetic-tenant"
    audit_record.phone = "5550100"
    audit = json.loads(SafeJsonFormatter().format(audit_record))

    assert audit["event"] == "sms_export_completed"
    assert audit["rows_exported"] == 2
    assert set(audit) == {"timestamp", "level", "event", "rows_exported"}


def test_missing_optional_member_fields_normalize_safely(tmp_path: Path) -> None:
    store = MemberStore(tmp_path / "members.sqlite3")
    eligible = member("SYN-M-447152", risk=4, opt_out="N")
    eligible.pop("risk_tier")
    eligible.pop("open_gaps")
    eligible.pop("preferred_language")
    eligible["first_name"] = ""
    eligible["last_name"] = None
    eligible["phone"] = ""
    eligible["birth_year"] = ""
    no_status = {"mbr_id": "SYN-M-810193"}
    missing_id = {"first_name": "not-retained"}
    page = write_page(
        tmp_path / "missing-optional-fields.json", [eligible, no_status, missing_id]
    )

    result = store.ingest_files("tenant-a", [page])
    member_with_missing_fields = store.get_member("tenant-a", "SYN-M-447152")
    unknown_member = store.get_member("tenant-a", "SYN-M-810193")

    assert result["rows_inserted"] == 2
    assert result["rows_rejected"] == 1
    assert member_with_missing_fields is not None
    assert member_with_missing_fields["first_name"] is None
    assert member_with_missing_fields["phone"] is None
    assert member_with_missing_fields["risk_tier"] is None
    assert member_with_missing_fields["open_gaps"] == []
    assert "missing_risk_tier" in member_with_missing_fields["quality_issues"]
    assert "missing_open_gaps" in member_with_missing_fields["quality_issues"]
    assert unknown_member is not None
    assert unknown_member["outreach_opt_out"] == "unknown"
    assert unknown_member["enrollment_status"] == "unknown"
    assert [row["mbr_id"] for row in store.worklist("tenant-a", "CM-A")] == [
        "SYN-M-447152"
    ]


def test_source_client_follows_next_page_and_reruns_partial_fetch_idempotently(
    tmp_path: Path,
) -> None:
    pages = {
        1: api_page([member("SYN-M-165703")], page=1, total_pages=3, next_page=2),
        2: api_page([member("SYN-M-194263")], page=2, total_pages=3, next_page=3),
        3: api_page([member("SYN-M-664661")], page=3, total_pages=3, next_page=None),
    }
    calls: list[int] = []
    fail_page_two = True

    def transport(url: str, headers: dict[str, str], timeout: float) -> bytes:
        nonlocal fail_page_two
        parsed = urlsplit(url)
        assert parsed.path == "/api/custom/member-feed"
        assert headers["Authorization"] == "Bearer synthetic-token"
        assert timeout == 2.0
        page = int(parse_qs(parsed.query)["page"][0])
        calls.append(page)
        if page == 2 and fail_page_two:
            raise SourceApiError("temporary outage", retryable=True)
        return json.dumps(pages[page]).encode()

    store = MemberStore(tmp_path / "members.sqlite3")
    client = MemberApiClient(
        "https://source.invalid/api",
        "/custom/member-feed",
        token="synthetic-token",
        timeout=2.0,
        max_attempts=2,
        transport=transport,
    )
    try:
        ingest_from_api(store, "tenant-a", client)
        raise AssertionError("first fetch should fail after exhausting retries")
    except SourceApiError:
        pass

    assert store.status("tenant-a")["records_loaded"] == 1
    fail_page_two = False
    result = ingest_from_api(store, "tenant-a", client)

    assert calls == [1, 2, 2, 1, 2, 3]
    assert result["rows_inserted"] == 2
    assert result["pages_processed"] == 3
    assert store.status("tenant-a")["records_loaded"] == 3


def test_source_client_follows_sample_next_page_urls(tmp_path: Path) -> None:
    fixtures = Path(__file__).parent.parent / "examples" / "synthetic"
    pages = {
        page_number: json.loads(
            (fixtures / f"members_page_{page_number}.json").read_text(
                encoding="utf-8"
            )
        )
        for page_number in (1, 2, 3)
    }
    calls: list[str] = []

    def transport(url: str, headers: dict[str, str], timeout: float) -> bytes:
        parsed = urlsplit(url)
        calls.append(url)
        page = int(parse_qs(parsed.query)["page"][0])
        return json.dumps(pages[page]).encode()

    client = MemberApiClient(
        "https://source.invalid",
        "/v1/members",
        transport=transport,
        min_request_interval=0,
    )
    store = MemberStore(tmp_path / "members.sqlite3")

    result = ingest_from_api(store, "tenant-demo", client)

    assert calls == [
        "https://source.invalid/v1/members?page=1",
        "https://source.invalid/v1/members?page=2",
        "https://source.invalid/v1/members?page=3",
    ]
    assert result["rows_inserted"] == 112
    assert result["rows_rejected"] == 0
    assert result["pages_processed"] == 3


def test_source_client_rejects_cross_origin_next_page_links() -> None:
    page = api_page(
        [member("SYN-M-165703")],
        page=1,
        total_pages=2,
        next_page="https://other.invalid/v1/members?page=2",
    )
    calls: list[str] = []

    def transport(url: str, headers: dict[str, str], timeout: float) -> bytes:
        calls.append(url)
        return json.dumps(page).encode()

    client = MemberApiClient(
        "https://source.invalid",
        "/v1/members",
        token="synthetic-token",
        transport=transport,
        min_request_interval=0,
    )

    try:
        list(client.pages())
        raise AssertionError("cross-origin pagination must be rejected")
    except SourceApiError as error:
        assert str(error) == "source next-page link is invalid"
    assert calls == ["https://source.invalid/v1/members?page=1"]


def test_source_client_rejects_inconsistent_page_metadata(tmp_path: Path) -> None:
    pages = {
        1: api_page([member("SYN-M-810193")], page=1, total_pages=2, next_page=2),
        2: api_page(
            [member("SYN-M-221211")],
            page=2,
            total_pages=2,
            next_page=None,
            snapshot_date="2026-12-10",
        ),
    }

    def transport(url: str, headers: dict[str, str], timeout: float) -> bytes:
        page = int(parse_qs(urlsplit(url).query)["page"][0])
        return json.dumps(pages[page]).encode()

    store = MemberStore(tmp_path / "metadata.sqlite3")
    client = MemberApiClient(
        "https://source.invalid", "/configured/path", transport=transport
    )

    try:
        ingest_from_api(store, "tenant-a", client)
        raise AssertionError("inconsistent snapshot dates must fail")
    except SourceApiError as error:
        assert str(error) == "source page metadata is inconsistent"
    assert store.status("tenant-a")["records_loaded"] == 1


def test_source_client_honors_retry_after_from_mocked_response() -> None:
    sleeps: list[float] = []
    responses = iter(
        [
            SourceApiError("rate limited", retryable=True, retry_after=2.5),
            json.dumps(
                api_page([member("SYN-M-447152")], page=1, total_pages=1, next_page=None)
            ).encode(),
        ]
    )

    def transport(url: str, headers: dict[str, str], timeout: float) -> bytes:
        response = next(responses)
        if isinstance(response, SourceApiError):
            raise response
        return response

    client = MemberApiClient(
        "https://source.invalid",
        "/configured/path",
        transport=transport,
        min_request_interval=0,
        sleeper=sleeps.append,
    )
    assert client.fetch_page(1)["page"] == 1
    assert sleeps == [2.5]
