# ingest-and-merge

A FastAPI service for ingest-and-merge workflows.

## Run locally

Create and activate a virtual environment, then install the project:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
uvicorn ingest_and_merge.main:app --reload
```

The health endpoint is available at [http://127.0.0.1:8000/health](http://127.0.0.1:8000/health). Interactive API documentation is at `/docs`.

Run tests with:

```bash
pytest
```
