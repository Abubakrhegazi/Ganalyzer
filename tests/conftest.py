import asyncio
import os
import pytest
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from sqlalchemy.pool import StaticPool

from app.database import Base, init_db
from app.models import job, report  # noqa: F401 — register models

# Use SQLite in-memory for unit/API tests.
# Note: JSONB columns degrade to JSON in SQLite — sufficient for unit tests.
TEST_DATABASE_URL = "sqlite+aiosqlite:///:memory:"


@pytest.fixture(scope="session", autouse=True)
def set_test_env(tmp_path_factory):
    """Set minimum required env vars for all tests so Settings() can instantiate."""
    os.environ.setdefault("DATABASE_URL", "sqlite+aiosqlite:///:memory:")
    os.environ.setdefault("REDIS_URL", "redis://localhost:6379/0")
    os.environ.setdefault("ANTHROPIC_API_KEY", "sk-test")
    # Clear lru_cache so tests that reload config get fresh Settings
    from app.config import get_settings
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture(scope="session")
def event_loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest.fixture(scope="session")
async def db_engine():
    engine = create_async_engine(
        TEST_DATABASE_URL,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield engine
    await engine.dispose()


@pytest.fixture
async def db_session(db_engine):
    session_factory = async_sessionmaker(
        db_engine, expire_on_commit=False, class_=AsyncSession
    )
    async with session_factory() as session:
        yield session
        await session.rollback()


@pytest.fixture
def test_client(db_engine):
    # Point the app's database module at the test engine before creating the app.
    # We use db_engine (not db_session) so the app's own session factory is
    # scoped per-request, just like production — avoiding session reuse across requests.
    import app.database as db_module

    db_module.engine = db_engine
    db_module.AsyncSessionLocal = async_sessionmaker(
        db_engine, expire_on_commit=False, class_=AsyncSession
    )

    from app.main import create_app
    application = create_app()

    with TestClient(application, raise_server_exceptions=True) as client:
        yield client
