from fastapi import FastAPI

app = FastAPI(
    title="Ingest and Merge",
    description="API service for ingest-and-merge workflows.",
    version="0.1.0",
)


@app.get("/health", tags=["health"])
def health_check() -> dict[str, str]:
    return {"status": "ok"}
