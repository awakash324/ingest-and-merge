# Member export demo service

A tenant-scoped test/demo FastAPI service that imports paginated member JSON and
recent claims into a persistent local SQLite store. It provides member lookup,
care-manager search/worklists, consent-gated local outcome persistence, health
checks, tenant-specific ingestion status, and static tenant-bound Bearer API-key
authentication.

## Assumptions

- The included member and claim data is synthetic; this demo is not approved for
  production PHI.
- `mbr_id` is the required member identifier. Missing or unknown consent is
  treated as unknown and suppresses outreach; only an explicit non-opt-out
  value permits a member into a worklist.
- The member-page `snapshot_date` versions profile data. `last_contact_at` is
  a separate event timestamp normalized to UTC. Claims are retained as
  informational records; their codes do not automatically close care gaps.
- Tenant access is selected by the `tenant_id` path and authorized by that
  tenant's unique static Bearer API key. The API does not provide user
  identities; keys are configured by the operator.
- SQLite persistence depends on mounting a persistent volume. The Docker image
  seeds bundled synthetic fixtures at startup; local `uvicorn` runs require a
  manual import. Neither workflow automatically loads or refreshes live source
  data.

## Cut List

- No worklist or review-queue UI; the worklist is API-only, with a JSON
  admin/status endpoint.
- No live upstream poller or scheduler; use the CLI or local JSON files to
  import data.
- No probabilistic/fuzzy member matching; records are keyed by exact `mbr_id`
  and tenant, with deterministic snapshot and event-time rules.
- No OAuth/SSO, user accounts, or role-based access control. This demo uses
  static per-tenant API keys and a separate admin key for `/metrics`; rotate
  keys through deployment secrets and restart the service.
- No encryption at rest or automatic retention/purge controls.

## Run locally

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
# Configure TENANT_API_KEYS and ADMIN_API_KEY as described in the API section.
uvicorn ingest_and_merge.main:app --reload --no-access-log
```

By default, the database is `data/members.sqlite3`. Set `MEMBER_STORE_PATH` to
choose another local file. Import supplied page responses directly with:

```bash
python -m ingest_and_merge.ingest --tenant-id tenant-123 page-1.json page-2.json page-3.json
```

For local endpoint testing, this repository includes the synthetic member,
claims, and metadata responses supplied in the conversation. Load the sample
members and claims with:

```bash
python -m ingest_and_merge.ingest \
  --tenant-id tenant-demo \
  --claims-file examples/synthetic/recent_claims.json \
  examples/synthetic/members_page_1.json \
  examples/synthetic/members_page_2.json \
  examples/synthetic/members_page_3.json
```

The sample metadata's `.example` base URL is documentation only; it is not a
live host and must not be contacted. The metadata file is not needed for local
fixture ingestion.

Fetching is disabled unless source settings are explicitly supplied. To import
from an API, configure its base URL, endpoint path, and (if required) bearer
token outside the code:

```bash
export MEMBER_SOURCE_BASE_URL="https://configured-source.example"
export MEMBER_SOURCE_PATH="/configured/member-endpoint"
export MEMBER_CLAIMS_SOURCE_PATH="/configured/recent-claims-endpoint"
export MEMBER_SOURCE_TOKEN="configured-token"
python -m ingest_and_merge.ingest --tenant-id tenant-123
```

The client requests page 1, follows each `next_page` value until it is null,
and validates page number, total-page count, and snapshot date across the
sequence. The source notes specify 50 records per page. The client observes the
documented three-requests-per-second limit
and honors `Retry-After` on HTTP 429; temporary network failures and HTTP 5xx
responses are retried.
Pages are committed as they arrive, so a failed run can safely restart at page
1; stable content IDs make already imported rows no-ops. The source host,
endpoint path, and authorization token are not built into the application.
`source.py` contains the HTTP client, pagination, retry, and rate-limit logic;
`source_ingest.py` separately connects fetched pages to the store. File-based
imports use the local JSON reader directly. API tests inject an in-memory
transport instead of contacting a live source, while file-import tests run the
real reader against temporary synthetic JSON pages.

Each member file is one JSON page with `snapshot_date`, `page`, `page_size`,
`total_pages`, `next_page`, and `data`. `mbr_id` is the required member-row
field. Other export fields may be absent, `null`, or empty: text/date/phone
fields normalize to `null`, missing `open_gaps` to `[]`, and missing or invalid
`risk_tier` to `null`. Missing enrollment or opt-out status normalizes to
`unknown`; such members are excluded from outreach. These fallback values and
malformed optional values are recorded as quality issues rather than rejecting
the whole member. Unknown extra row fields are ignored. Pages can be passed in
any order. The loader supports repeated ingestion and stores one record per
distinct tenant/member/snapshot content. Recent claims from a `{ "data": [...] }`
response can also be imported from a JSON file with `--claims-file
recent_claims.json`, or fetched from the explicitly configured
`MEMBER_CLAIMS_SOURCE_PATH`. The service associates claims by `mbr_id` within
the same tenant; it retains `code`, dates, and informational `note` without
interpreting code meanings.

## API

- `GET /healthz` is a liveness check; `GET /readyz` checks database readiness.
- `GET /metrics` exposes aggregate Prometheus text-format metrics. It requires
  the separate admin Bearer token and has no tenant, member, or care-manager
  labels.
- `POST /v1/tenants/{tenant_id}/members/lookup` looks up a member; send `mbr_id`
  in the JSON body. Requires that tenant's Bearer token.
- `POST /v1/tenants/{tenant_id}/members/search` searches members; send
  `care_manager`, `limit`, and `offset` in the JSON body. Requires that
  tenant's Bearer token.
- `GET /v1/tenants/{tenant_id}/exports/sms.csv` downloads the minimal SMS CSV
  contract; requires that tenant's Bearer token.
- `POST /v1/tenants/{tenant_id}/worklists/care-manager` returns the care
  manager's worklist; send `care_manager` in the JSON body. Requires that
  tenant's Bearer token.
- `POST /v1/tenants/{tenant_id}/outcomes` persists a local outcome using
  `mbr_id`, `last_contact_at`, and `last_contact_outcome`; it accepts writes
  only for a member in that tenant who is active and explicitly not opted out.
  Repeating the same event is idempotent. Requires that tenant's Bearer token.
- `GET /v1/tenants/{tenant_id}/admin/status` reports that tenant's aggregate
  records, members, outcomes, ingestion time, rejected rows, and data-quality
  issue count. Requires that tenant's Bearer token.

Tenant API keys are configured as a JSON object in `TENANT_API_KEYS`, mapping
each `tenant_id` to its own unique, static API key. Keys must contain at least
32 non-whitespace ASCII characters. Set a separate unique key in
`ADMIN_API_KEY` for the service-wide `/metrics` endpoint. Keys are read when
the app starts; rotate them by updating the deployment secret and restarting
the service. Generate keys once and keep them in a deployment secret manager;
do not commit keys to the repository or regenerate them on every restart.
Use HTTPS for remote deployments so Bearer tokens are not sent over plaintext
connections.

For local testing, generate a tenant key and an admin key once, then store
their values in your shell or local secret manager:

```bash
python -c 'import secrets; print(secrets.token_urlsafe(32))'
```

Set the generated values (replace the example tenant ID if needed):

```bash
export TENANT_DEMO_API_KEY='paste-generated-tenant-key-here'
export ADMIN_API_KEY='paste-a-different-generated-admin-key-here'
export TENANT_API_KEYS="{\"tenant-demo\":\"$TENANT_DEMO_API_KEY\"}"
```

### Test with authentication

The `TENANT_API_KEYS` setting is a JSON object used by the service, not the
value to paste into Swagger. For example, the mapping
`{"tenant-demo":"<tenant-key>"}` configures the raw `<tenant-key>` for
`tenant-demo`. Keep that raw tenant key available in a password manager or
share it with testers through a secure channel; never put it in this README,
an issue, or a pull request.

Open Swagger at `http://localhost:8000/docs` for a local service or
`https://<your-render-service>.onrender.com/docs` for Render. Click
**Authorize** and enter only the raw tenant key mapped to `tenant-demo`—do not
include the JSON object or a `Bearer ` prefix. Then use `tenant-demo` for the
`tenant_id` path parameter. The tenant key authorizes lookup, search, worklist,
outcome, and tenant admin/status routes. `ADMIN_API_KEY` is a separate key
used only for `/metrics`; testers do not need it for tenant API testing.

For example, tenant status is a `GET` with no request body:

```text
GET /v1/tenants/tenant-demo/admin/status
```

Member lookup is a `POST` with this JSON body:

```json
{"mbr_id":"SYN-M-165703"}
```

Every tenant data endpoint requires a Bearer token mapped to the `tenant_id`
in its path; a tenant key cannot authorize requests for another tenant.
Missing or invalid credentials are rejected. If key configuration is absent,
protected endpoints fail closed with HTTP 503. `/healthz` and `/readyz` remain
public and return only minimal health state. Member IDs and care-manager
filters go in JSON request bodies, never in URLs.

### Client-neutral SMS export

The authenticated `GET /v1/tenants/{tenant_id}/exports/sms.csv` endpoint returns
the same client-neutral contract to any authorized consumer: only `phone_e164`
and `preferred_language`. It includes
members whose enrollment status is `active` or `pending`, whose available
`outreach_opt_out` value is exactly `not_opted_out`, and whose phone passes the
service's ten-digit US phone validation. Phones are formatted as `+1` E.164
numbers. Preferred-language values are preserved (including Spanish); missing
language values are blank. Member IDs, names, demographics, enrollment and
consent fields, care-management details, risk and care-gap data, claims, and
outcomes are omitted.

No client-specific route or credentials are required: every consumer uses this
same contract and authenticates with the existing tenant-scoped Bearer key.
That key also authorizes broader tenant endpoints, so provide it only to
authorized operators through the approved secure process. `not_opted_out` is
the only consent-related signal currently available in the source data; it
does **not** establish affirmative SMS consent. Unknown or opted-out consent,
deceased or unknown enrollment status, and missing or invalid phone numbers
are excluded. Hannah Varga's compliance review must confirm the consent policy
before production outreach. The export request emits a structured audit event
containing only its timestamp and exported row count, with no tenant or member
data.

Download and inspect the CSV locally; this example does not send data to a
consumer:

```bash
curl "$API_BASE_URL/v1/tenants/tenant-demo/exports/sms.csv" \
  -H "Authorization: Bearer $TENANT_DEMO_API_KEY" \
  -o sms-export.csv
```

The Docker/Render deployment seeds bundled synthetic records once on its
persistent disk and does not automatically fetch live data. The endpoint is
available after the new application version is deployed; a code change does
not itself redeploy or update the service. Synthetic fixtures are for local
testing only, not production outreach.

Set the base URL for the environment being tested:

```bash
export API_BASE_URL='http://localhost:8000'
# For Render, use https://<your-render-service>.onrender.com instead.
```

```bash
# Look up one member
curl -X POST "$API_BASE_URL/v1/tenants/tenant-demo/members/lookup" \
  -H "Authorization: Bearer $TENANT_DEMO_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"mbr_id":"SYN-M-165703"}'

# Search for members assigned to a care manager
curl -X POST "$API_BASE_URL/v1/tenants/tenant-demo/members/search" \
  -H "Authorization: Bearer $TENANT_DEMO_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"care_manager":"CM-A","limit":100,"offset":0}'

# Get the prioritized worklist for a care manager
curl -X POST "$API_BASE_URL/v1/tenants/tenant-demo/worklists/care-manager" \
  -H "Authorization: Bearer $TENANT_DEMO_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"care_manager":"CM-A"}'

# Read tenant-specific ingestion status
curl "$API_BASE_URL/v1/tenants/tenant-demo/admin/status" \
  -H "Authorization: Bearer $TENANT_DEMO_API_KEY"

# Scrape aggregate service metrics
curl "$API_BASE_URL/metrics" \
  -H "Authorization: Bearer $ADMIN_API_KEY"
```

Care-manager worklists are persisted in the indexed `care_manager_worklist`
projection, not assembled by the worklist request. Snapshot, claim, and outcome
changes refresh affected members in the same SQLite transaction. Existing
databases are backfilled once when the projection is initialized.

All member, claim, outcome, search, worklist, status, and ingestion operations
require a tenant ID. `member_snapshots` uses composite primary key
`(tenant_id, member_id, snapshot_date)` and stores a separate deterministic
`payload_hash`. The logical member identity is `(tenant_id, mbr_id)`; a member
can have one accepted snapshot per date. Re-importing the same key and payload
is a no-op. A different payload at the same key is rejected and tombstones
that snapshot key, so neither arrival order nor a later replay picks a winner.
Claims and local outcomes also use tenant-scoped keys and tenant-filtered
queries. Claims are associated by `mbr_id` within the same tenant, returned
newest-received first, and their codes/notes are preserved without assigning
clinical meaning.

The worklist includes only active members whose opt-out marker explicitly
normalizes to not opted out. Blank opt-out markers are unknown and excluded;
`yes`, `y`, `true`, and `1` mean opted out, while `no`, `n`, `false`, and `0`
mean not opted out. Lookup redacts phone numbers for members who are opted out,
have unknown opt-out status, or are not active. Search is tenant-scoped but
includes all enrollment/opt-out statuses.

Rejected source rows are quarantined in the tenant-scoped
`dead_letter_rows` table with a reason code and source identity, so operators
can inspect or replay them through controlled database tooling. The table
preserves the original rejected row and can therefore contain PHI; it is not
exposed by an HTTP endpoint. `merge_decisions` stores tenant-scoped decisions
for accepted, duplicate, and conflicting snapshots and the selected latest
profile/contact values, including reason codes and content hashes. These
records are also not served over HTTP. Replays are idempotent for both tables.

`/metrics` reports service-wide counters and gauges, including processed,
inserted, rejected, and quality-flagged rows, stored snapshots/claims/outcomes,
worklist entries, dead letters, and merge decisions. Metrics deliberately
omit labels to avoid exposing tenant or member identifiers.

## Code structure

`main.py` wires the application. API route handlers live in `routers/`,
request/response models in `schemas.py`, and the request-scoped store dependency
in `dependencies.py`. SQLite persistence stays in `store.py`; external HTTP
clients are in `source.py`, with ingestion orchestration in `source_ingest.py`.
Source-data normalization rules live in `normalization.py`, separate from
generic logging utilities in `utils.py`.

## Merge and quality rules

The export provides a profile `snapshot_date` and a separate
`last_contact_at` event timestamp. Profile fields come from the latest snapshot
date, while contact time/outcome come from the latest valid contact timestamp.
All timestamps must include a timezone and are normalized to UTC. A contact
later than its snapshot is retained and flagged as
`contact_after_snapshot_date`; it does not change profile ordering. If two
different records tie on snapshot or contact time, the lexicographically
greatest stable SHA-256 payload hash wins for contact events, independent of
file arrival order. Snapshot-date conflicts are rejected as described above.
Exact repeated content is ignored.

The metadata notes define `risk_tier` as stratification and `open_gaps` as gaps
open as of the snapshot; codes are not interpreted by this service.
`last_contact_at` is the latest logged outreach event and remains separate
from profile versioning. The worklist includes only `active` members whose
opt-out marker explicitly normalizes to not opted out. Blank markers are
unknown and excluded; `yes`, `y`, `true`, and `1` mean opted out, while `no`,
`n`, `false`, and `0` mean not opted out. `pending` and `deceased` members are
excluded. Lookup/search redact phone numbers for opted-out, unknown, or
non-active members.

`risk_tier` must be 1–4. `open_gaps` is treated as a set of gap codes. Worklist
order is an explicit demo default: higher risk tier first, then more open gaps,
then oldest contact (null first), then member ID. Uncommon language codes are
retained as provided; sex is never inferred from names. Malformed phone values
are nulled and flagged as `invalid_phone` without rejecting otherwise valid
rows; phone numbers must contain exactly 10 digits and cannot be all zeroes.
The quality flag remains visible on worklist entries. A contact after the
snapshot is retained and flagged.

The source notes do not define a local outcomes payload schema, so this demo
uses the source's existing `mbr_id`, `last_contact_at`, and
`last_contact_outcome` field names for its local outcome endpoint. Outcomes are
stored separately under a deterministic content hash and included when
selecting the latest contact event; they do not alter profile snapshot
ordering. This local persistence does not call the source's unimplemented
outcomes endpoint.

## Privacy and deployment notes

Ingestion logs contain only fixed event names and aggregate counts; they do not
include tenant IDs, member IDs, names, phone numbers, row values, or file paths.
Member IDs and care-manager filters are sent in request bodies, never URLs.
Disable HTTP access logs (`--no-access-log`) in custom deployments as a defense
in depth. The status route is aggregate-only.

This is a test/demo service, not production PHI storage. It uses static
tenant-bound Bearer API keys, but does not provide user identities, roles,
encryption-at-rest, retention controls, or a clinical policy engine. Dead-letter
rows preserve rejected source payloads, and
merge audit rows retain member identifiers and content hashes; these are
database data, not log fields, and can contain PHI or member-linked information.
They have no automated retention or purge policy. Do not expose this demo to
untrusted networks or load production PHI. No live source was contacted. The
`examples/synthetic/` fixtures are the provided synthetic member, claims, and
metadata responses.

## Docker

The image seeds the bundled synthetic pages for `tenant-demo` at startup. A
marker under `/data` prevents repeated startup imports when that directory
persists. On Render Free, `/data` is ephemeral, so a replacement container
seeds the demo records again; user-created data is not durable there.

```bash
docker build -t member-export-service .
docker run --rm -p 8000:8000 \
  -v "$PWD/data:/data" \
  -e MEMBER_STORE_PATH=/data/members.sqlite3 \
  -e TENANT_API_KEYS="$TENANT_API_KEYS" \
  -e ADMIN_API_KEY="$ADMIN_API_KEY" \
  member-export-service
```

## Deploy on Render

The root `render.yaml` defines a Docker web service with `/readyz` health
checks, the required API-key secrets, and a 1 GB persistent disk mounted at
`/data` for SQLite. Deploy it from the Render Dashboard by creating a Blueprint
from this repository's `main` branch. The disk requires a paid Render service
plan; do not remove it if the database must survive restarts and deployments.
The disk is for a single service instance, which matches this SQLite setup.

When Render prompts for `TENANT_API_KEYS` and `ADMIN_API_KEY`, provide unique
random secrets through the dashboard or a secret manager. `TENANT_API_KEYS`
must be a JSON object mapping each allowed tenant ID to its unique key. Never
commit the values to the repository.

The container automatically seeds the bundled synthetic fixtures for
`tenant-demo` on startup, writing to `/data/members.sqlite3`. The marker on
`/data` avoids recording another import batch on restarts when the filesystem
persists. Render Free has ephemeral storage, so a new container gets a fresh
database and reseeds the sample data; changes made through the API do not
survive replacement. Use the service's HTTPS URL and the `tenant-demo` Bearer
key to test API endpoints. `/healthz` and `/readyz` are public; tenant routes
require the matching tenant key, while `/metrics` requires `ADMIN_API_KEY`.

For other hosted platforms, use the repository's Dockerfile, honor the
platform's assigned `PORT`, mount persistent storage at `/data`, and set
`MEMBER_STORE_PATH=/data/members.sqlite3`. Configure `/readyz` as the health
check path and provide `TENANT_API_KEYS` and `ADMIN_API_KEY` through the
platform's secret manager. The bundled demo fixtures are seeded automatically;
do not use this startup seed for production member data.

Run tests with `pytest`.
