import argparse
import json
import os
import sys

from ingest_and_merge.source import (
    MemberApiClient,
    RecentClaimsClient,
    RequestRateLimiter,
    SourceApiError,
)
from ingest_and_merge.source_ingest import ingest_from_api, ingest_recent_claims
from ingest_and_merge.store import MemberStore
from ingest_and_merge.utils import logger


def main() -> int:
    parser = argparse.ArgumentParser(description="Load member export JSON pages.")
    parser.add_argument("--tenant-id", required=True, help="Tenant scope for these export pages")
    parser.add_argument(
        "--source-base-url",
        default=os.environ.get("MEMBER_SOURCE_BASE_URL"),
        help="Configured source API base URL (or MEMBER_SOURCE_BASE_URL)",
    )
    parser.add_argument(
        "--source-path",
        default=os.environ.get("MEMBER_SOURCE_PATH"),
        help="Configured source endpoint path (or MEMBER_SOURCE_PATH)",
    )
    parser.add_argument(
        "--claims-source-path",
        default=os.environ.get("MEMBER_CLAIMS_SOURCE_PATH"),
        help="Configured claims endpoint path (or MEMBER_CLAIMS_SOURCE_PATH)",
    )
    parser.add_argument(
        "--claims-file",
        help="Local JSON response containing recent claims",
    )
    parser.add_argument("files", nargs="*", help="Local JSON export page(s) to load")
    args = parser.parse_args()
    if args.claims_file and args.claims_source_path:
        parser.error("provide a claims source path or a claims file, not both")
    try:
        if args.source_base_url:
            if args.files or args.claims_file:
                parser.error("provide source configuration or local page files, not both")
            if not args.source_path:
                parser.error("set --source-path or MEMBER_SOURCE_PATH when using the source API")
            store = MemberStore.from_environment()
            rate_limiter = RequestRateLimiter()
            client = MemberApiClient(
                args.source_base_url,
                args.source_path,
                token=os.environ.get("MEMBER_SOURCE_TOKEN"),
                rate_limiter=rate_limiter,
            )
            result = ingest_from_api(store, args.tenant_id, client)
            if args.claims_source_path:
                claims_client = RecentClaimsClient(
                    args.source_base_url,
                    args.claims_source_path,
                    token=os.environ.get("MEMBER_SOURCE_TOKEN"),
                    rate_limiter=rate_limiter,
                )
                claims_result = ingest_recent_claims(store, args.tenant_id, claims_client)
                for key in ("rows_seen", "rows_inserted", "rows_rejected", "quality_issues"):
                    result[key] += claims_result[key]
        else:
            if not args.files and not args.claims_file:
                parser.error("configure a source base URL or provide local JSON page files")
            store = MemberStore.from_environment()
            result = {
                "rows_seen": 0,
                "rows_inserted": 0,
                "rows_rejected": 0,
                "quality_issues": 0,
                "pages_processed": 0,
            }
            if args.files:
                page_result = store.ingest_files(args.tenant_id, args.files)
                for key in result:
                    result[key] += page_result[key]
            if args.claims_file:
                with open(args.claims_file, encoding="utf-8-sig") as stream:
                    claims_result = store.ingest_claims(args.tenant_id, json.load(stream))
                for key in ("rows_seen", "rows_inserted", "rows_rejected", "quality_issues"):
                    result[key] += claims_result[key]
    except (OSError, ValueError, SourceApiError) as error:
        logger.error(
            "member_export_ingest_failed",
            extra={"error_type": type(error).__name__},
        )
        print(f"member export ingestion failed ({type(error).__name__})", file=sys.stderr)
        return 1
    print(
        " ".join(
            f"{key}={value}"
            for key, value in result.items()
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
