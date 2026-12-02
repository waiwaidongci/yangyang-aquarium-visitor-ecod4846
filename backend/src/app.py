from contextlib import asynccontextmanager
import logging

from typing import Annotated

from fastapi import Depends, FastAPI, Query

from src.cache import client
from src.config import settings
from src.database import migrate, pool
from src.domain import contract, decision
from src.enums import Role
from src.errors import configure_errors
from src.middleware import limit_body, request_context
from src.models import audit
from src.routes import auth, datasets, reviews, runs, streaming
from src.security import require


@asynccontextmanager
async def lifespan(_app):
    settings.validate()
    pool.open(wait=True)
    try:
        migrate()
        if settings.seed_demo:
            from scripts.seed_demo import seed
            try:
                seed()
            except Exception:
                logging.getLogger(__name__).exception("Demo seed failed")
        yield
    finally:
        client.close()
        pool.close()


app = FastAPI(title=contract.TITLE, description=contract.WORKFLOW, version="1.0.0", lifespan=lifespan, docs_url=None, redoc_url=None)
configure_errors(app)
app.middleware("http")(limit_body)
app.middleware("http")(request_context)
for router in (auth.router, datasets.router, runs.router, reviews.router, streaming.router):
    app.include_router(router, prefix="/api")


@app.get("/healthz", tags=["Operations"])
def health():
    with pool.connection() as conn:
        conn.execute("SELECT 1").fetchone()
    client.ping()
    return {"status": "healthy", "project": contract.SLUG, "postgres": "ready", "redis": "ready"}


@app.get("/api/workflow", tags=["Operations"])
def workflow():
    return {
        "project": contract.SLUG, "title": contract.TITLE, "method": contract.METHOD,
        "team": contract.TEAM, "workflow": contract.WORKFLOW, "downstream": contract.DOWNSTREAM,
        "resource": f"/api/{contract.RESOURCE}", "sample_file": contract.SAMPLE_FILE,
        "observation": contract.Observation.model_json_schema(),
        "parameters": contract.Parameters.model_json_schema(),
        "handoff_rule": decision.RULE, "handoff_route": "/api/runs/{run_id}/release/visitor-station-replays",
        "streaming": {
            "resource": "/api/streaming/shifts",
            "description": "边收会话边派复看：独立正常样本校准，整班各站各段共用 alpha_shift 误派上限，"
                           "越线按巡场名额派单；修复回执按实际修复时刻重启监测；晚到记录按发生时间补算，"
                           "证据不足的待到场单撤下并收回执，已到场照占名额；原派单依据可回读。",
            "routes": {
                "create_shift": "POST /api/streaming/shifts",
                "list_shifts": "GET /api/streaming/shifts",
                "shift_detail": "GET /api/streaming/shifts/{shift_id}",
                "events": "GET /api/streaming/shifts/{shift_id}/events",
                "ingest_sessions": "POST /api/streaming/shifts/{shift_id}/sessions",
                "submit_backfill": "POST /api/streaming/shifts/{shift_id}/backfills",
                "confirm_backfill": "POST /api/streaming/shifts/{shift_id}/backfills/{batch_id}/confirm",
                "arrival": "POST /api/streaming/orders/{order_id}/arrival",
                "repair_receipt": "POST /api/streaming/orders/{order_id}/repair-receipt",
                "dispatch_basis": "GET /api/streaming/orders/{order_id}/basis",
            },
        },
    }


@app.get("/api/audit", tags=["Operations"])
def recent_audit(
    limit: Annotated[int, Query(ge=1, le=100)] = 30,
    _user=Depends(require(Role.REVIEWER)),
):
    with pool.connection() as conn:
        return audit.recent(conn, limit)
