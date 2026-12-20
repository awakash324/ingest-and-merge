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
CMD ["sh", "-c", "exec uvicorn ingest_and_merge.main:app --host 0.0.0.0 --port \"${PORT:-8000}\" --no-access-log"]
