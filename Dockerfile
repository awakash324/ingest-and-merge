FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    MEMBER_STORE_PATH=/data/members.sqlite3

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY examples ./examples
RUN pip install --no-cache-dir .

EXPOSE 8000
VOLUME ["/data"]
CMD ["sh", "-c", "set -e; if [ ! -f /data/.synthetic-fixtures-seeded ]; then python -m ingest_and_merge.ingest --tenant-id tenant-demo --claims-file examples/synthetic/recent_claims.json examples/synthetic/members_page_1.json examples/synthetic/members_page_2.json examples/synthetic/members_page_3.json; touch /data/.synthetic-fixtures-seeded; fi; exec uvicorn ingest_and_merge.main:app --host 0.0.0.0 --port \"${PORT:-8000}\" --no-access-log"]
