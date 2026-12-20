from ingest_and_merge.source import MemberApiClient, RecentClaimsClient
from ingest_and_merge.store import MemberStore


def ingest_from_api(
    store: MemberStore, tenant_id: str, client: MemberApiClient
) -> dict[str, int]:
    totals = {
        "rows_seen": 0,
        "rows_inserted": 0,
        "rows_rejected": 0,
        "quality_issues": 0,
        "pages_processed": 0,
    }
    for document in client.pages():
        result = store.ingest_pages(tenant_id, [document])
        for key in totals:
            totals[key] += result[key]
    return totals


def ingest_recent_claims(
    store: MemberStore, tenant_id: str, client: RecentClaimsClient
) -> dict[str, int]:
    return store.ingest_claims(tenant_id, client.fetch_claims_document())
