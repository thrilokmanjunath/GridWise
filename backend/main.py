"""GRIDWISE FastAPI application."""
from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from backend.api import analytics, datasets, ml, processing, reports
from backend.api.deps import ApiError, get_registry
from backend.services import jobs as job_service
from backend.services import serving_reader as sr
from config.logging_config import get_logger
from config.settings import get_settings

log = get_logger("api")


@asynccontextmanager
async def lifespan(app: FastAPI):
    n = job_service.reconcile_orphans(get_registry())
    if n:
        log.warning("marked orphaned jobs as failed", extra={"count": n})
    yield


def create_app() -> FastAPI:
    s = get_settings()
    app = FastAPI(title="GRIDWISE API", version="1.0.0", lifespan=lifespan, debug=False,
                  docs_url="/api/docs", openapi_url="/api/openapi.json", redoc_url=None)
    app.add_middleware(CORSMiddleware, allow_origins=s.cors_origins, allow_methods=["GET", "POST", "PATCH"],
                       allow_headers=["Content-Type"], allow_credentials=False)

    def err(status: int, code: str, message: str, details=None) -> JSONResponse:
        return JSONResponse(status_code=status, content={"error": {"code": code, "message": message, "details": details}})

    @app.exception_handler(ApiError)
    async def _api_error(_: Request, e: ApiError):
        return err(e.status, e.code, e.message, e.details)

    @app.exception_handler(sr.NotReady)
    async def _not_ready(_: Request, e: sr.NotReady):
        return err(409, "not_ready", str(e))

    @app.exception_handler(sr.NotFound)
    async def _not_found(_: Request, e: sr.NotFound):
        return err(404, "not_found", str(e))

    @app.exception_handler(RequestValidationError)
    async def _validation(_: Request, e: RequestValidationError):
        details = [{"loc": list(x.get("loc", [])), "msg": x.get("msg")} for x in e.errors()]
        return err(422, "validation_error", "request validation failed", details)

    @app.exception_handler(Exception)
    async def _unhandled(request: Request, e: Exception):
        # logged in full server-side; the client never sees tracebacks or paths
        log.exception("unhandled error", extra={"path": request.url.path})
        return err(500, "internal_error", "an internal error occurred; see server logs")

    @app.get("/api/health", tags=["health"])
    def health():
        reg = get_registry()
        active = (reg.get_active_dataset() or {}).get("dataset_id")
        checks = {"registry": "ok"}
        ready = False
        if active:
            ready = (sr.base_dir(active) / "meter_summary").exists()
        checks["serving_mart"] = "ok" if ready else "missing"
        return {"status": "ok" if ready else "degraded", "environment": s.environment, "lake_mode": s.lake_mode,
                "lake_root": s.lake_root, "spark_master": s.spark_master, "active_dataset": active,
                "serving_ready": ready, "checks": checks}

    for r in (datasets.router, processing.router, analytics.router, ml.router, reports.router):
        app.include_router(r)
    return app


app = create_app()
