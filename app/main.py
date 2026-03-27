from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.routes import health, jobs
from app.config import get_settings
from app.database import init_db


@asynccontextmanager
async def lifespan(app: FastAPI):
    import app.database as _db
    _owned = _db.engine is None
    if _owned:
        settings = get_settings()
        init_db(settings.DATABASE_URL)
    yield
    if _owned and _db.engine:
        await _db.engine.dispose()


def create_app() -> FastAPI:
    app = FastAPI(
        title="git-conflict-analyzer",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.include_router(health.router, tags=["health"])
    app.include_router(jobs.router, tags=["jobs"])
    return app


app = create_app()
