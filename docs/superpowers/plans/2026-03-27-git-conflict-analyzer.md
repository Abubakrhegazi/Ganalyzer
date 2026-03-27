# git-conflict-analyzer Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a FastAPI service that analyzes GitHub repositories for merge conflict risk and returns a structured JSON report via async jobs.

**Architecture:** Celery workers (backed by Redis) execute a four-stage pipeline: fetch GitHub data → score conflict signals → call Claude API → persist report. FastAPI handles job submission, status polling, and manual retry. PostgreSQL stores jobs and reports; APScheduler runs nightly TTL cleanup in the worker process.

**Tech Stack:** FastAPI, SQLAlchemy (async), PostgreSQL, asyncpg, Alembic, Celery, Redis, PyGitHub, Anthropic SDK, APScheduler, httpx, Pydantic Settings, pytest, pytest-asyncio

---

## File Map

| File | Responsibility |
|---|---|
| `pyproject.toml` | Dependencies, pytest config, tool settings |
| `.env.example` | All env var stubs |
| `Dockerfile` | Single-stage image for API + worker |
| `docker-compose.yml` | api, worker, redis, db services |
| `app/main.py` | FastAPI app factory, lifespan |
| `app/config.py` | Pydantic Settings, `get_settings()` |
| `app/database.py` | Async engine, `AsyncSessionLocal`, `Base` |
| `app/exceptions.py` | Typed domain exceptions |
| `app/models/job.py` | `Job` ORM model, `JobStatus` enum |
| `app/models/report.py` | `Report` ORM model |
| `app/schemas/job.py` | `AnalyzeRequest`, `JobResponse`, `JobCreatedResponse` |
| `app/schemas/report.py` | `ReportSchema` |
| `app/api/deps.py` | `get_db`, `get_github_token` |
| `app/api/routes/health.py` | `GET /health` |
| `app/api/routes/jobs.py` | All job endpoints |
| `app/services/github_service.py` | PyGitHub wrapper, `RepoData` dataclasses |
| `app/services/conflict_analyzer.py` | Signal scoring, `analyze()` |
| `app/services/claude_service.py` | Claude API call, prompt builder |
| `app/services/webhook_service.py` | Webhook HTTP delivery |
| `app/utils/retry.py` | `retry_async` helper |
| `app/worker/celery_app.py` | Celery app factory, worker signals |
| `app/worker/tasks.py` | `run_pipeline` task with stage routing |
| `app/worker/scheduler.py` | APScheduler nightly cleanup |
| `alembic/env.py` | Async-aware Alembic environment |
| `alembic/versions/001_initial.py` | Initial migration |
| `tests/conftest.py` | Test DB engine, session, FastAPI client fixtures |
| `tests/test_config.py` | Settings defaults and overrides |
| `tests/test_schemas.py` | Schema validation |
| `tests/test_health.py` | Health endpoint |
| `tests/test_deps.py` | Token resolution logic |
| `tests/test_github_service.py` | GitHub service with mocked PyGitHub |
| `tests/test_conflict_analyzer.py` | Signal scoring with fixture data |
| `tests/test_claude_service.py` | Claude service with mocked Anthropic |
| `tests/test_webhook_service.py` | Webhook delivery with mocked httpx |
| `tests/test_tasks.py` | Pipeline tasks in eager mode |
| `tests/test_scheduler.py` | APScheduler cleanup |
| `tests/test_jobs_api.py` | All job endpoints |

---

## Task 1: Project Scaffolding

**Files:**
- Create: `pyproject.toml`
- Create: `.env.example`
- Create: `Dockerfile`
- Create: `docker-compose.yml`
- Create: `app/__init__.py`
- Create: `app/models/__init__.py`
- Create: `app/schemas/__init__.py`
- Create: `app/api/__init__.py`
- Create: `app/api/routes/__init__.py`
- Create: `app/services/__init__.py`
- Create: `app/worker/__init__.py`
- Create: `app/utils/__init__.py`
- Create: `tests/__init__.py`

- [ ] **Step 1: Create `pyproject.toml`**

```toml
[tool.poetry]
name = "git-conflict-analyzer"
version = "0.1.0"
description = "Async FastAPI service for GitHub merge conflict risk analysis"
authors = []
packages = [{include = "app"}]

[tool.poetry.dependencies]
python = "^3.11"
fastapi = "^0.115"
uvicorn = {extras = ["standard"], version = "^0.34"}
sqlalchemy = {extras = ["asyncio"], version = "^2.0"}
asyncpg = "^0.30"
alembic = "^1.14"
pydantic-settings = "^2.7"
PyGithub = "^2.5"
anthropic = "^0.49"
celery = {extras = ["redis"], version = "^5.4"}
redis = "^5.2"
apscheduler = "^3.10"
httpx = "^0.28"
python-dotenv = "^1.0"

[tool.poetry.group.dev.dependencies]
pytest = "^8.3"
pytest-asyncio = "^0.24"
pytest-mock = "^3.14"
anyio = {extras = ["trio"], version = "^4.7"}
aiosqlite = "^0.20"

[tool.pytest.ini_options]
asyncio_mode = "auto"
testpaths = ["tests"]

[build-system]
requires = ["poetry-core"]
build-backend = "poetry.core.masonry.api"
```

- [ ] **Step 2: Create `.env.example`**

```dotenv
DATABASE_URL=postgresql+asyncpg://postgres:postgres@localhost:5432/git_conflict_analyzer
REDIS_URL=redis://localhost:6379/0
GITHUB_TOKEN=ghp_your_token_here
ANTHROPIC_API_KEY=sk-ant-your_key_here
CLAUDE_MODEL=claude-sonnet-4-6
ANALYSIS_WINDOW_DAYS=90
REPORT_TTL_DAYS=30
MAX_RETRIES=3
WEBHOOK_TIMEOUT_SECONDS=10
```

- [ ] **Step 3: Create `Dockerfile`**

```dockerfile
FROM python:3.11-slim

WORKDIR /app

RUN pip install poetry==1.8.3
COPY pyproject.toml poetry.lock* ./
RUN poetry config virtualenvs.create false && poetry install --no-interaction --no-ansi

COPY . .

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
```

- [ ] **Step 4: Create `docker-compose.yml`**

```yaml
version: "3.9"

services:
  db:
    image: postgres:16-alpine
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: git_conflict_analyzer
    ports:
      - "5432:5432"
    volumes:
      - pgdata:/var/lib/postgresql/data

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"

  api:
    build: .
    command: uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
    ports:
      - "8000:8000"
    env_file: .env
    depends_on:
      - db
      - redis

  worker:
    build: .
    command: celery -A app.worker.celery_app:celery_app worker --loglevel=info -c 4
    env_file: .env
    depends_on:
      - db
      - redis

volumes:
  pgdata:
```

- [ ] **Step 5: Create all `__init__.py` files**

```bash
touch app/__init__.py \
      app/models/__init__.py \
      app/schemas/__init__.py \
      app/api/__init__.py \
      app/api/routes/__init__.py \
      app/services/__init__.py \
      app/worker/__init__.py \
      app/utils/__init__.py \
      tests/__init__.py
```

- [ ] **Step 6: Install dependencies**

```bash
poetry install
```

Expected: Dependencies installed without errors.

- [ ] **Step 7: Commit**

```bash
git init
git add pyproject.toml .env.example Dockerfile docker-compose.yml app/ tests/
git commit -m "chore: project scaffolding"
```

---

## Task 2: Config

**Files:**
- Create: `app/config.py`
- Create: `tests/test_config.py`

- [ ] **Step 1: Write the failing tests**

```python
# tests/test_config.py
import pytest
from pydantic import ValidationError

def test_default_analysis_window_days(monkeypatch):
    monkeypatch.delenv("ANALYSIS_WINDOW_DAYS", raising=False)
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://x:x@localhost/test")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test")
    from importlib import reload
    import app.config as cfg_module
    reload(cfg_module)
    s = cfg_module.Settings()
    assert s.ANALYSIS_WINDOW_DAYS == 90

def test_default_report_ttl(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://x:x@localhost/test")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test")
    monkeypatch.delenv("REPORT_TTL_DAYS", raising=False)
    from importlib import reload
    import app.config as cfg_module
    reload(cfg_module)
    s = cfg_module.Settings()
    assert s.REPORT_TTL_DAYS == 30

def test_default_max_retries(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://x:x@localhost/test")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test")
    monkeypatch.delenv("MAX_RETRIES", raising=False)
    from importlib import reload
    import app.config as cfg_module
    reload(cfg_module)
    s = cfg_module.Settings()
    assert s.MAX_RETRIES == 3

def test_default_claude_model(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://x:x@localhost/test")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test")
    monkeypatch.delenv("CLAUDE_MODEL", raising=False)
    from importlib import reload
    import app.config as cfg_module
    reload(cfg_module)
    s = cfg_module.Settings()
    assert s.CLAUDE_MODEL == "claude-sonnet-4-6"

def test_env_override(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://x:x@localhost/test")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test")
    monkeypatch.setenv("MAX_RETRIES", "5")
    from importlib import reload
    import app.config as cfg_module
    reload(cfg_module)
    s = cfg_module.Settings()
    assert s.MAX_RETRIES == 5
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
pytest tests/test_config.py -v
```

Expected: `ModuleNotFoundError: No module named 'app.config'`

- [ ] **Step 3: Write `app/config.py`**

```python
from functools import lru_cache
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    DATABASE_URL: str
    REDIS_URL: str
    GITHUB_TOKEN: str = ""
    ANTHROPIC_API_KEY: str
    CLAUDE_MODEL: str = "claude-sonnet-4-6"
    ANALYSIS_WINDOW_DAYS: int = 90
    REPORT_TTL_DAYS: int = 30
    MAX_RETRIES: int = 3
    WEBHOOK_TIMEOUT_SECONDS: int = 10

    model_config = {"env_file": ".env", "extra": "ignore"}


@lru_cache
def get_settings() -> Settings:
    return Settings()
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
pytest tests/test_config.py -v
```

Expected: 5 passed

- [ ] **Step 5: Commit**

```bash
git add app/config.py tests/test_config.py
git commit -m "feat: add Pydantic Settings config"
```

---

## Task 3: Database, ORM Models

**Files:**
- Create: `app/database.py`
- Create: `app/models/job.py`
- Create: `app/models/report.py`
- Create: `tests/test_models.py`

- [ ] **Step 1: Write failing model tests**

```python
# tests/test_models.py
import uuid
from datetime import datetime, timezone, timedelta
from app.models.job import Job, JobStatus
from app.models.report import Report


def test_job_status_enum_values():
    assert JobStatus.PENDING == "pending"
    assert JobStatus.RUNNING == "running"
    assert JobStatus.COMPLETED == "completed"
    assert JobStatus.FAILED == "failed"


def test_job_has_required_columns():
    cols = {c.key for c in Job.__table__.columns}
    assert {"id", "repo_url", "status", "stage", "since", "until",
            "retry_count", "error_code", "error_detail", "retryable",
            "webhook_url", "celery_task_id", "created_at", "expires_at"}.issubset(cols)


def test_report_has_required_columns():
    cols = {c.key for c in Report.__table__.columns}
    assert {"id", "job_id", "summary", "conflict_hotspots",
            "contributor_overlap", "contributor_profiles",
            "claude_analysis", "created_at"}.issubset(cols)


def test_job_report_relationship():
    # relationship declared
    assert hasattr(Job, "report")
    assert hasattr(Report, "job")
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
pytest tests/test_models.py -v
```

Expected: `ModuleNotFoundError: No module named 'app.models.job'`

- [ ] **Step 3: Write `app/database.py`**

```python
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    pass


def _make_engine(url: str):
    return create_async_engine(url, echo=False, pool_pre_ping=True)


# Lazily initialized; call init_db(url) from lifespan or tests
engine = None
AsyncSessionLocal = None


def init_db(url: str):
    global engine, AsyncSessionLocal
    engine = _make_engine(url)
    AsyncSessionLocal = async_sessionmaker(
        engine, expire_on_commit=False, class_=AsyncSession
    )
```

- [ ] **Step 4: Write `app/models/job.py`**

```python
import uuid
from datetime import datetime, timezone
from enum import Enum as PyEnum

from sqlalchemy import Boolean, DateTime, Enum, Integer, String, Text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database import Base


class JobStatus(str, PyEnum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


class Job(Base):
    __tablename__ = "jobs"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    repo_url: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[JobStatus] = mapped_column(
        Enum(JobStatus, name="jobstatus"), nullable=False, default=JobStatus.PENDING
    )
    stage: Mapped[str | None] = mapped_column(String(100), nullable=True)
    since: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    until: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    retry_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    error_code: Mapped[str | None] = mapped_column(String(100), nullable=True)
    error_detail: Mapped[str | None] = mapped_column(Text, nullable=True)
    retryable: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    webhook_url: Mapped[str | None] = mapped_column(Text, nullable=True)
    celery_task_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        nullable=False,
    )
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )

    report: Mapped["Report"] = relationship(  # noqa: F821
        "Report", back_populates="job", uselist=False, cascade="all, delete-orphan"
    )
```

- [ ] **Step 5: Write `app/models/report.py`**

```python
import uuid
from datetime import datetime, timezone

from sqlalchemy import DateTime, ForeignKey
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database import Base


class Report(Base):
    __tablename__ = "reports"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    job_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("jobs.id", ondelete="CASCADE"),
        unique=True,
        nullable=False,
    )
    summary: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    conflict_hotspots: Mapped[list] = mapped_column(JSONB, nullable=False, default=list)
    contributor_overlap: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    contributor_profiles: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    claude_analysis: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        nullable=False,
    )

    job: Mapped["Job"] = relationship("Job", back_populates="report")  # noqa: F821
```

- [ ] **Step 6: Run model tests**

```bash
pytest tests/test_models.py -v
```

Expected: 4 passed

- [ ] **Step 7: Commit**

```bash
git add app/database.py app/models/ tests/test_models.py
git commit -m "feat: add SQLAlchemy async database and ORM models"
```

---

## Task 4: Alembic Migrations

**Files:**
- Create: `alembic.ini`
- Create: `alembic/env.py`
- Create: `alembic/script.py.mako`
- Create: `alembic/versions/001_initial.py`

- [ ] **Step 1: Initialize Alembic**

```bash
alembic init alembic
```

- [ ] **Step 2: Replace `alembic/env.py` with async-aware version**

```python
import asyncio
from logging.config import fileConfig

from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import async_engine_from_config

from alembic import context
from app.database import Base
from app.models import job, report  # noqa: F401 — registers models with Base

config = context.config
if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def run_migrations_offline() -> None:
    url = config.get_main_option("sqlalchemy.url")
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection: Connection) -> None:
    context.configure(connection=connection, target_metadata=target_metadata)
    with context.begin_transaction():
        context.run_migrations()


async def run_async_migrations() -> None:
    connectable = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)
    await connectable.dispose()


def run_migrations_online() -> None:
    asyncio.run(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
```

- [ ] **Step 3: Update `alembic.ini` sqlalchemy.url line**

Find `sqlalchemy.url = driver://user:pass@localhost/dbname` in `alembic.ini` and replace with:

```ini
sqlalchemy.url = %(DATABASE_URL)s
```

- [ ] **Step 4: Create initial migration**

```bash
DATABASE_URL=postgresql+asyncpg://postgres:postgres@localhost:5432/git_conflict_analyzer \
  alembic revision --autogenerate -m "initial"
```

This generates `alembic/versions/<hash>_initial.py`. Open it and verify it contains `create_table` calls for both `jobs` and `reports`.

- [ ] **Step 5: Apply migration to local dev DB (requires running PostgreSQL)**

```bash
DATABASE_URL=postgresql+asyncpg://postgres:postgres@localhost:5432/git_conflict_analyzer \
  alembic upgrade head
```

Expected: Both tables created with no errors.

- [ ] **Step 6: Commit**

```bash
git add alembic/ alembic.ini
git commit -m "feat: add Alembic migrations for jobs and reports tables"
```

---

## Task 5: Pydantic Schemas

**Files:**
- Create: `app/schemas/report.py`
- Create: `app/schemas/job.py`
- Create: `tests/test_schemas.py`

- [ ] **Step 1: Write failing schema tests**

```python
# tests/test_schemas.py
import uuid
from datetime import datetime, timezone
from app.schemas.report import ReportSchema
from app.schemas.job import AnalyzeRequest, JobResponse, JobCreatedResponse
from app.models.job import JobStatus


def test_report_schema_from_dict():
    r = ReportSchema(
        summary={"overview": "test"},
        conflict_hotspots=[{"path": "foo.py", "score": 3.0}],
        contributor_overlap={"foo.py": ["alice"]},
        contributor_profiles={"alice": {"total_commits": 5}},
        claude_analysis={"risk_assessment": "low"},
    )
    assert r.summary["overview"] == "test"
    assert r.conflict_hotspots[0]["path"] == "foo.py"


def test_analyze_request_defaults():
    r = AnalyzeRequest(repo_url="https://github.com/owner/repo")
    assert r.since is None
    assert r.until is None
    assert r.webhook_url is None


def test_analyze_request_with_dates():
    r = AnalyzeRequest(
        repo_url="https://github.com/owner/repo",
        since=datetime(2024, 1, 1, tzinfo=timezone.utc),
        until=datetime(2025, 1, 1, tzinfo=timezone.utc),
    )
    assert r.since.year == 2024


def test_job_response_with_error():
    r = JobResponse(
        job_id=uuid.uuid4(),
        status=JobStatus.FAILED,
        stage="fetch_data",
        retry_count=3,
        expires_at=datetime(2026, 4, 26, tzinfo=timezone.utc),
        error_code="GITHUB_RATE_LIMIT",
        error_detail="Rate limit exceeded",
        retryable=True,
        report=None,
    )
    assert r.retryable is True
    assert r.report is None


def test_job_created_response():
    r = JobCreatedResponse(
        job_id=uuid.uuid4(),
        status=JobStatus.PENDING,
        expires_at=datetime(2026, 4, 26, tzinfo=timezone.utc),
    )
    assert r.status == JobStatus.PENDING
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
pytest tests/test_schemas.py -v
```

Expected: `ModuleNotFoundError: No module named 'app.schemas.report'`

- [ ] **Step 3: Write `app/schemas/report.py`**

```python
from pydantic import BaseModel


class ReportSchema(BaseModel):
    summary: dict
    conflict_hotspots: list
    contributor_overlap: dict
    contributor_profiles: dict
    claude_analysis: dict
```

- [ ] **Step 4: Write `app/schemas/job.py`**

```python
import uuid
from datetime import datetime
from typing import Optional

from pydantic import BaseModel

from app.models.job import JobStatus
from app.schemas.report import ReportSchema


class AnalyzeRequest(BaseModel):
    repo_url: str
    since: Optional[datetime] = None
    until: Optional[datetime] = None
    webhook_url: Optional[str] = None


class JobCreatedResponse(BaseModel):
    job_id: uuid.UUID
    status: JobStatus
    expires_at: datetime


class JobResponse(BaseModel):
    job_id: uuid.UUID
    status: JobStatus
    stage: Optional[str] = None
    retry_count: int
    expires_at: datetime
    error_code: Optional[str] = None
    error_detail: Optional[str] = None
    retryable: Optional[bool] = None
    report: Optional[ReportSchema] = None

    model_config = {"from_attributes": True}
```

- [ ] **Step 5: Run tests to verify they pass**

```bash
pytest tests/test_schemas.py -v
```

Expected: 5 passed

- [ ] **Step 6: Commit**

```bash
git add app/schemas/ tests/test_schemas.py
git commit -m "feat: add Pydantic request/response schemas"
```

---

## Task 6: App Exceptions

**Files:**
- Create: `app/exceptions.py`

- [ ] **Step 1: Write `app/exceptions.py`**

No test needed — these are just typed exception classes used as signal carriers.

```python
class GitHubRepoNotFoundError(Exception):
    """Repository does not exist or is not accessible."""


class GitHubAuthFailedError(Exception):
    """GitHub token is invalid or lacks required permissions."""


class GitHubRateLimitError(Exception):
    """GitHub API rate limit exceeded."""


class ClaudeRateLimitError(Exception):
    """Anthropic API rate limit exceeded."""


class ClaudeAPIError(Exception):
    """Anthropic API returned a 5xx error."""


class AnalysisError(Exception):
    """Unexpected error in conflict scoring logic."""


class WebhookDeliveryError(Exception):
    """Webhook endpoint was unreachable or returned an error."""


# Maps exception types to (error_code, retryable)
EXCEPTION_MAP: dict[type[Exception], tuple[str, bool]] = {
    GitHubRepoNotFoundError: ("GITHUB_REPO_NOT_FOUND", False),
    GitHubAuthFailedError: ("GITHUB_AUTH_FAILED", False),
    GitHubRateLimitError: ("GITHUB_RATE_LIMIT", True),
    ClaudeRateLimitError: ("CLAUDE_RATE_LIMIT", True),
    ClaudeAPIError: ("CLAUDE_API_ERROR", True),
    AnalysisError: ("ANALYSIS_ERROR", False),
    WebhookDeliveryError: ("WEBHOOK_DELIVERY_FAILED", True),
}
```

- [ ] **Step 2: Commit**

```bash
git add app/exceptions.py
git commit -m "feat: add domain exception classes with error code map"
```

---

## Task 7: FastAPI App + Health Endpoint

**Files:**
- Create: `app/main.py`
- Create: `app/api/routes/health.py`
- Create: `tests/test_health.py`

- [ ] **Step 1: Write failing health test**

```python
# tests/test_health.py
from fastapi.testclient import TestClient


def test_health_returns_200(test_client):
    response = test_client.get("/health")
    assert response.status_code == 200


def test_health_response_body(test_client):
    response = test_client.get("/health")
    assert response.json() == {"status": "ok"}
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
pytest tests/test_health.py -v
```

Expected: fixture `test_client` not found (conftest not yet created)

- [ ] **Step 3: Write `app/api/routes/health.py`**

```python
from fastapi import APIRouter

router = APIRouter()


@router.get("/health")
async def health():
    return {"status": "ok"}
```

- [ ] **Step 4: Write `app/main.py`**

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.routes import health, jobs
from app.config import get_settings
from app.database import init_db


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    init_db(settings.DATABASE_URL)
    yield
    from app.database import engine
    if engine:
        await engine.dispose()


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
```

- [ ] **Step 5: Create a stub `app/api/routes/jobs.py`** (full implementation in Task 17)

```python
from fastapi import APIRouter

router = APIRouter()
```

- [ ] **Step 6: Create `tests/conftest.py`**

```python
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
```

- [ ] **Step 7: Run health tests**

```bash
pytest tests/test_health.py -v
```

Expected: 2 passed

- [ ] **Step 8: Commit**

```bash
git add app/main.py app/api/routes/health.py app/api/routes/jobs.py tests/conftest.py tests/test_health.py
git commit -m "feat: add FastAPI app factory and health endpoint"
```

---

## Task 8: API Dependencies

**Files:**
- Create: `app/api/deps.py`
- Create: `tests/test_deps.py`

- [ ] **Step 1: Write failing dependency tests**

```python
# tests/test_deps.py
import pytest
from fastapi import HTTPException
from unittest.mock import patch


@pytest.mark.asyncio
async def test_get_github_token_from_header():
    from app.api.deps import get_github_token
    token = await get_github_token(x_github_token="ghp_header_token")
    assert token == "ghp_header_token"


@pytest.mark.asyncio
async def test_get_github_token_falls_back_to_env(monkeypatch):
    from app.api.deps import get_github_token
    from app import config as cfg
    with patch.object(cfg.get_settings(), "GITHUB_TOKEN", "ghp_env_token"):
        token = await get_github_token(x_github_token=None)
        assert token == "ghp_env_token"


@pytest.mark.asyncio
async def test_get_github_token_raises_401_when_missing():
    from app.api.deps import get_github_token
    from app import config as cfg
    with patch.object(cfg.get_settings(), "GITHUB_TOKEN", ""):
        with pytest.raises(HTTPException) as exc_info:
            await get_github_token(x_github_token=None)
        assert exc_info.value.status_code == 401
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
pytest tests/test_deps.py -v
```

Expected: `ModuleNotFoundError: No module named 'app.api.deps'`

- [ ] **Step 3: Write `app/api/deps.py`**

```python
from typing import AsyncGenerator, Optional

from fastapi import Header, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

import app.database as _db
from app.config import get_settings


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    # Access AsyncSessionLocal through the module so we always get the
    # initialized value set by init_db() in the lifespan, not the None
    # that would be captured by a top-level `from app.database import` import.
    async with _db.AsyncSessionLocal() as session:
        yield session


async def get_github_token(
    x_github_token: Optional[str] = Header(default=None, alias="X-GitHub-Token"),
) -> str:
    settings = get_settings()
    token = x_github_token or settings.GITHUB_TOKEN
    if not token:
        raise HTTPException(
            status_code=401,
            detail="GitHub token required. Supply X-GitHub-Token header or set GITHUB_TOKEN env var.",
        )
    return token
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
pytest tests/test_deps.py -v
```

Expected: 3 passed

- [ ] **Step 5: Commit**

```bash
git add app/api/deps.py tests/test_deps.py
git commit -m "feat: add API dependencies for DB session and GitHub token resolution"
```

---

## Task 9: GitHub Service

**Files:**
- Create: `app/services/github_service.py`
- Create: `tests/test_github_service.py`

- [ ] **Step 1: Write failing tests**

```python
# tests/test_github_service.py
import pytest
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch, PropertyMock
from app.services.github_service import GitHubService, RepoData, CommitData, PullRequestData
from app.exceptions import GitHubRepoNotFoundError, GitHubRateLimitError, GitHubAuthFailedError


def _make_mock_commit(sha, message, author_login, date, parents, files):
    c = MagicMock()
    c.sha = sha
    c.commit.message = message
    c.commit.author.date = date
    c.author.login = author_login
    c.parents = [MagicMock(sha=p) for p in parents]
    c.files = [MagicMock(filename=f) for f in files]
    return c


def _make_mock_pr(number, title, state, created_at, merged_at, files, author):
    pr = MagicMock()
    pr.number = number
    pr.title = title
    pr.state = state
    pr.created_at = created_at
    pr.merged_at = merged_at
    pr.user.login = author
    pr.get_files.return_value = [MagicMock(filename=f) for f in files]
    return pr


@pytest.mark.asyncio
async def test_fetch_returns_repo_data():
    since = datetime(2024, 1, 1, tzinfo=timezone.utc)
    until = datetime(2024, 12, 31, tzinfo=timezone.utc)

    mock_commit = _make_mock_commit(
        "abc123", "fix: bug", "alice",
        datetime(2024, 6, 1, tzinfo=timezone.utc),
        [], ["src/main.py"]
    )
    mock_pr = _make_mock_pr(
        1, "PR 1", "closed",
        datetime(2024, 5, 1, tzinfo=timezone.utc),
        datetime(2024, 5, 15, tzinfo=timezone.utc),
        ["src/main.py"], "bob"
    )

    with patch("app.services.github_service.Github") as MockGithub:
        mock_repo = MagicMock()
        MockGithub.return_value.get_repo.return_value = mock_repo
        mock_repo.get_commits.return_value = [mock_commit]
        mock_repo.get_pulls.return_value = [mock_pr]

        svc = GitHubService("fake-token")
        result = await svc.fetch("https://github.com/owner/repo", since, until)

    assert isinstance(result, RepoData)
    assert len(result.commits) == 1
    assert result.commits[0].sha == "abc123"
    assert result.commits[0].author_login == "alice"
    assert "src/main.py" in result.commits[0].files_changed
    assert len(result.merged_prs) == 1
    assert result.merged_prs[0].number == 1


@pytest.mark.asyncio
async def test_fetch_raises_repo_not_found():
    from github.GithubException import UnknownObjectException
    with patch("app.services.github_service.Github") as MockGithub:
        MockGithub.return_value.get_repo.side_effect = UnknownObjectException(
            404, {"message": "Not Found"}, {}
        )
        svc = GitHubService("fake-token")
        with pytest.raises(GitHubRepoNotFoundError):
            await svc.fetch("https://github.com/owner/repo",
                            datetime(2024, 1, 1, tzinfo=timezone.utc),
                            datetime(2024, 12, 31, tzinfo=timezone.utc))


@pytest.mark.asyncio
async def test_fetch_raises_rate_limit():
    from github.GithubException import RateLimitExceededException
    with patch("app.services.github_service.Github") as MockGithub:
        MockGithub.return_value.get_repo.side_effect = RateLimitExceededException(
            403, {"message": "rate limit"}, {}
        )
        svc = GitHubService("fake-token")
        with pytest.raises(GitHubRateLimitError):
            await svc.fetch("https://github.com/owner/repo",
                            datetime(2024, 1, 1, tzinfo=timezone.utc),
                            datetime(2024, 12, 31, tzinfo=timezone.utc))


def test_parse_repo_owner_repo():
    from app.services.github_service import _parse_repo_path
    assert _parse_repo_path("https://github.com/owner/repo") == "owner/repo"
    assert _parse_repo_path("https://github.com/owner/repo/") == "owner/repo"
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
pytest tests/test_github_service.py -v
```

Expected: `ModuleNotFoundError: No module named 'app.services.github_service'`

- [ ] **Step 3: Write `app/services/github_service.py`**

```python
import asyncio
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

from github import Github
from github.GithubException import (
    BadCredentialsException,
    RateLimitExceededException,
    UnknownObjectException,
)

from app.exceptions import (
    GitHubAuthFailedError,
    GitHubRateLimitError,
    GitHubRepoNotFoundError,
)


def _parse_repo_path(repo_url: str) -> str:
    parts = repo_url.rstrip("/").split("/")
    return f"{parts[-2]}/{parts[-1]}"


@dataclass
class CommitData:
    sha: str
    message: str
    author_login: str
    committed_at: datetime
    parent_shas: list[str] = field(default_factory=list)
    files_changed: list[str] = field(default_factory=list)


@dataclass
class PullRequestData:
    number: int
    title: str
    state: str
    created_at: datetime
    merged_at: Optional[datetime]
    files_changed: list[str] = field(default_factory=list)
    author_login: str = ""


@dataclass
class RepoData:
    commits: list[CommitData]
    merged_prs: list[PullRequestData]
    open_prs: list[PullRequestData]


class GitHubService:
    def __init__(self, token: str):
        self._client = Github(token)

    def _fetch_sync(self, repo_url: str, since: datetime, until: datetime) -> RepoData:
        repo_path = _parse_repo_path(repo_url)
        try:
            repo = self._client.get_repo(repo_path)
        except UnknownObjectException:
            raise GitHubRepoNotFoundError(f"Repository '{repo_path}' not found")
        except RateLimitExceededException as e:
            raise GitHubRateLimitError(str(e))
        except BadCredentialsException as e:
            raise GitHubAuthFailedError(str(e))

        commits: list[CommitData] = []
        try:
            for c in repo.get_commits(since=since, until=until):
                commits.append(
                    CommitData(
                        sha=c.sha,
                        message=c.commit.message,
                        author_login=c.author.login if c.author else "unknown",
                        committed_at=c.commit.author.date,
                        parent_shas=[p.sha for p in c.parents],
                        files_changed=[f.filename for f in c.files],
                    )
                )
        except RateLimitExceededException as e:
            raise GitHubRateLimitError(str(e))

        merged_prs: list[PullRequestData] = []
        open_prs: list[PullRequestData] = []
        try:
            for pr in repo.get_pulls(state="all", sort="updated", direction="desc"):
                if pr.created_at < since:
                    break
                files = [f.filename for f in pr.get_files()]
                pr_data = PullRequestData(
                    number=pr.number,
                    title=pr.title,
                    state=pr.state,
                    created_at=pr.created_at,
                    merged_at=pr.merged_at,
                    files_changed=files,
                    author_login=pr.user.login if pr.user else "unknown",
                )
                if pr.merged_at:
                    merged_prs.append(pr_data)
                elif pr.state == "open":
                    open_prs.append(pr_data)
        except RateLimitExceededException as e:
            raise GitHubRateLimitError(str(e))

        return RepoData(commits=commits, merged_prs=merged_prs, open_prs=open_prs)

    async def fetch(self, repo_url: str, since: datetime, until: datetime) -> RepoData:
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, self._fetch_sync, repo_url, since, until)
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
pytest tests/test_github_service.py -v
```

Expected: 4 passed

- [ ] **Step 5: Commit**

```bash
git add app/services/github_service.py tests/test_github_service.py
git commit -m "feat: add GitHub service with PyGitHub wrapper"
```

---

## Task 10: Conflict Analyzer

**Files:**
- Create: `app/services/conflict_analyzer.py`
- Create: `tests/test_conflict_analyzer.py`

- [ ] **Step 1: Write failing tests**

```python
# tests/test_conflict_analyzer.py
from datetime import datetime, timezone, timedelta
from app.services.github_service import RepoData, CommitData, PullRequestData
from app.services.conflict_analyzer import analyze, _compute_signal_b, _compute_signal_c, _compute_signal_a


def _dt(days_ago: int) -> datetime:
    return datetime.now(timezone.utc) - timedelta(days=days_ago)


def test_signal_b_counts_merge_commits():
    commits = [
        CommitData("a1", "merge", "alice", _dt(5), ["p1", "p2"], ["src/foo.py"]),
        CommitData("a2", "feat", "alice", _dt(4), ["a1"], ["src/foo.py"]),
    ]
    result = _compute_signal_b(commits)
    assert result.get("src/foo.py") == 1


def test_signal_b_ignores_non_merge_commits():
    commits = [
        CommitData("a1", "feat", "alice", _dt(5), ["parent"], ["src/bar.py"]),
    ]
    result = _compute_signal_b(commits)
    assert "src/bar.py" not in result


def test_signal_c_counts_pr_co_modification():
    merged = [
        PullRequestData(1, "PR1", "closed", _dt(10), _dt(5), ["src/foo.py"], "alice"),
    ]
    open_prs = [
        PullRequestData(2, "PR2", "open", _dt(8), None, ["src/foo.py"], "bob"),
    ]
    result = _compute_signal_c(merged, open_prs)
    assert result.get("src/foo.py") == 1


def test_signal_c_no_overlap_different_files():
    merged = [
        PullRequestData(1, "PR1", "closed", _dt(10), _dt(5), ["src/foo.py"], "alice"),
    ]
    open_prs = [
        PullRequestData(2, "PR2", "open", _dt(8), None, ["src/bar.py"], "bob"),
    ]
    result = _compute_signal_c(merged, open_prs)
    assert "src/foo.py" not in result


def test_signal_a_counts_churn_overlap():
    commits = [
        CommitData("a1", "feat", "alice", _dt(5), [], ["src/foo.py"]),
        CommitData("a2", "feat", "bob", _dt(4), [], ["src/foo.py"]),  # within 7-day window
    ]
    result = _compute_signal_a(commits)
    assert result.get("src/foo.py", 0) >= 1


def test_analyze_returns_sorted_hotspots():
    commits = [
        CommitData("m1", "merge", "alice", _dt(5), ["p1", "p2"], ["src/hot.py"]),
        CommitData("m2", "merge", "bob", _dt(4), ["p3", "p4"], ["src/hot.py"]),
        CommitData("a1", "feat", "charlie", _dt(3), ["m2"], ["src/cold.py"]),
    ]
    merged = [
        PullRequestData(1, "PR1", "closed", _dt(10), _dt(5), ["src/hot.py"], "alice"),
    ]
    open_prs = [
        PullRequestData(2, "PR2", "open", _dt(8), None, ["src/hot.py"], "bob"),
    ]
    data = RepoData(commits=commits, merged_prs=merged, open_prs=open_prs)
    result = analyze(data)

    assert len(result.conflict_hotspots) >= 1
    assert result.conflict_hotspots[0]["path"] == "src/hot.py"
    assert result.conflict_hotspots[0]["score"] > 0
    assert "contributor_overlap" in result.__dict__
    assert "contributor_profiles" in result.__dict__


def test_analyze_contributor_profiles_include_all_authors():
    commits = [
        CommitData("a1", "feat", "alice", _dt(3), [], ["src/foo.py"]),
        CommitData("a2", "feat", "bob", _dt(2), [], ["src/foo.py"]),
    ]
    data = RepoData(commits=commits, merged_prs=[], open_prs=[])
    result = analyze(data)
    assert "alice" in result.contributor_profiles
    assert "bob" in result.contributor_profiles


def test_analyze_empty_repo():
    data = RepoData(commits=[], merged_prs=[], open_prs=[])
    result = analyze(data)
    assert result.conflict_hotspots == []
    assert result.contributor_overlap == {}
    assert result.contributor_profiles == {}
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
pytest tests/test_conflict_analyzer.py -v
```

Expected: `ModuleNotFoundError: No module named 'app.services.conflict_analyzer'`

- [ ] **Step 3: Write `app/services/conflict_analyzer.py`**

```python
from dataclasses import dataclass, field
from collections import defaultdict
from datetime import timedelta

from app.services.github_service import CommitData, PullRequestData, RepoData

# Scoring constants
B_WEIGHT = 3.0   # merge commit conflict signal
C_WEIGHT = 3.0   # PR co-modification signal
A_WEIGHT = 0.1   # churn overlap weight multiplier
CHURN_WINDOW_DAYS = 7


@dataclass
class AnalysisResult:
    conflict_hotspots: list[dict]
    contributor_overlap: dict[str, list[str]]
    contributor_profiles: dict[str, dict]


def _compute_signal_b(commits: list[CommitData]) -> dict[str, int]:
    """Files touched by merge commits (2+ parents)."""
    counts: dict[str, int] = defaultdict(int)
    for c in commits:
        if len(c.parent_shas) >= 2:
            for f in c.files_changed:
                counts[f] += 1
    return dict(counts)


def _compute_signal_c(
    merged_prs: list[PullRequestData],
    open_prs: list[PullRequestData],
) -> dict[str, int]:
    """Files in both a merged PR and an open PR that was open at merge time."""
    counts: dict[str, int] = defaultdict(int)
    for merged in merged_prs:
        if not merged.merged_at:
            continue
        merged_files = set(merged.files_changed)
        for open_pr in open_prs:
            if open_pr.created_at <= merged.merged_at:
                for f in merged_files & set(open_pr.files_changed):
                    counts[f] += 1
    return dict(counts)


def _compute_signal_a(commits: list[CommitData]) -> dict[str, int]:
    """Files touched by multiple contributors within CHURN_WINDOW_DAYS."""
    counts: dict[str, int] = defaultdict(int)
    sorted_commits = sorted(commits, key=lambda c: c.committed_at)
    for i, base in enumerate(sorted_commits):
        window_end = base.committed_at + timedelta(days=CHURN_WINDOW_DAYS)
        base_files = set(base.files_changed)
        for j in range(i + 1, len(sorted_commits)):
            other = sorted_commits[j]
            if other.committed_at > window_end:
                break
            if other.author_login != base.author_login:
                for f in base_files & set(other.files_changed):
                    counts[f] += 1
    return dict(counts)


def analyze(data: RepoData) -> AnalysisResult:
    signal_b = _compute_signal_b(data.commits)
    signal_c = _compute_signal_c(data.merged_prs, data.open_prs)
    signal_a = _compute_signal_a(data.commits)

    all_files = set(signal_b) | set(signal_c) | set(signal_a)

    # contributor map: file -> list of distinct authors
    contributor_overlap: dict[str, list[str]] = {}
    for path in all_files:
        authors = list({c.author_login for c in data.commits if path in c.files_changed})
        contributor_overlap[path] = authors

    hotspots: list[dict] = []
    for path in all_files:
        b = signal_b.get(path, 0)
        c = signal_c.get(path, 0)
        a = signal_a.get(path, 0)
        score = round((b * B_WEIGHT + c * C_WEIGHT) * (1 + a * A_WEIGHT), 2)
        hotspots.append(
            {
                "path": path,
                "score": score,
                "merge_conflict_count": b,
                "pr_overlap_count": c,
                "churn_overlap_count": a,
                "contributors": contributor_overlap.get(path, []),
            }
        )

    hotspots.sort(key=lambda h: h["score"], reverse=True)

    # contributor profiles
    all_authors = {c.author_login for c in data.commits}
    hotspot_threshold = hotspots[0]["score"] * 0.3 if hotspots else 0
    contributor_profiles: dict[str, dict] = {}

    for login in all_authors:
        author_commits = [c for c in data.commits if c.author_login == login]
        author_files = {f for c in author_commits for f in c.files_changed}
        hotspot_files = [
            h["path"]
            for h in hotspots
            if h["score"] >= hotspot_threshold and login in h["contributors"]
        ]
        overlap_events = sum(
            1 for path, authors in contributor_overlap.items()
            if login in authors and (signal_b.get(path, 0) > 0 or signal_c.get(path, 0) > 0)
        )
        contributor_profiles[login] = {
            "total_commits": len(author_commits),
            "files_touched": len(author_files),
            "hotspot_files": hotspot_files,
            "overlap_events": overlap_events,
        }

    return AnalysisResult(
        conflict_hotspots=hotspots,
        contributor_overlap=contributor_overlap,
        contributor_profiles=contributor_profiles,
    )
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
pytest tests/test_conflict_analyzer.py -v
```

Expected: 8 passed

- [ ] **Step 5: Commit**

```bash
git add app/services/conflict_analyzer.py tests/test_conflict_analyzer.py
git commit -m "feat: add conflict analyzer with B/C primary and A weight signals"
```

---

## Task 11: Claude Service

**Files:**
- Create: `app/services/claude_service.py`
- Create: `tests/test_claude_service.py`

- [ ] **Step 1: Write failing tests**

```python
# tests/test_claude_service.py
import json
import pytest
from unittest.mock import MagicMock, patch
from app.services.claude_service import ClaudeService
from app.exceptions import ClaudeRateLimitError, ClaudeAPIError


def _make_analysis_input():
    return {
        "conflict_hotspots": [{"path": "src/main.py", "score": 9.0}],
        "contributor_overlap": {"src/main.py": ["alice", "bob"]},
        "contributor_profiles": {"alice": {"total_commits": 10}},
    }


def test_analyze_returns_summary_and_claude_analysis():
    response_payload = {
        "summary": {
            "overview": "High risk detected",
            "total_hotspot_files": 1,
            "high_risk_files": ["src/main.py"],
            "key_findings": ["alice and bob frequently co-modify main.py"],
        },
        "claude_analysis": {
            "risk_assessment": "High",
            "recommendations": ["Coordinate PRs between alice and bob"],
            "team_coordination": "Use PR reviews",
        },
    }

    mock_message = MagicMock()
    mock_message.content = [MagicMock(text=json.dumps(response_payload))]

    with patch("app.services.claude_service.Anthropic") as MockAnthropic:
        MockAnthropic.return_value.messages.create.return_value = mock_message
        svc = ClaudeService()
        summary, claude_analysis = svc.analyze(_make_analysis_input())

    assert summary["overview"] == "High risk detected"
    assert "recommendations" in claude_analysis


def test_analyze_raises_rate_limit_error():
    from anthropic import RateLimitError
    with patch("app.services.claude_service.Anthropic") as MockAnthropic:
        MockAnthropic.return_value.messages.create.side_effect = RateLimitError(
            message="rate limit", response=MagicMock(status_code=429, headers={}), body={}
        )
        svc = ClaudeService()
        with pytest.raises(ClaudeRateLimitError):
            svc.analyze(_make_analysis_input())


def test_analyze_raises_claude_api_error_on_5xx():
    from anthropic import InternalServerError
    with patch("app.services.claude_service.Anthropic") as MockAnthropic:
        MockAnthropic.return_value.messages.create.side_effect = InternalServerError(
            message="server error", response=MagicMock(status_code=500, headers={}), body={}
        )
        svc = ClaudeService()
        with pytest.raises(ClaudeAPIError):
            svc.analyze(_make_analysis_input())


def test_build_prompt_includes_json_data():
    svc = ClaudeService()
    prompt = svc._build_prompt(_make_analysis_input())
    assert "src/main.py" in prompt
    assert "JSON" in prompt
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
pytest tests/test_claude_service.py -v
```

Expected: `ModuleNotFoundError: No module named 'app.services.claude_service'`

- [ ] **Step 3: Write `app/services/claude_service.py`**

```python
import json

from anthropic import Anthropic, InternalServerError, RateLimitError

from app.config import get_settings
from app.exceptions import ClaudeAPIError, ClaudeRateLimitError


class ClaudeService:
    def __init__(self):
        settings = get_settings()
        self._client = Anthropic(api_key=settings.ANTHROPIC_API_KEY)
        self._model = settings.CLAUDE_MODEL

    def _build_prompt(self, analysis_input: dict) -> str:
        return f"""You are analyzing a GitHub repository for merge conflict risk.

Given the conflict analysis data below, provide:
1. An executive summary of conflict risk
2. Key risk areas and actionable recommendations
3. Team coordination suggestions

Analysis data:
{json.dumps(analysis_input, indent=2)}

Respond ONLY with valid JSON in this exact shape:
{{
    "summary": {{
        "overview": "<2-3 sentence summary>",
        "total_hotspot_files": <int>,
        "high_risk_files": ["<path>"],
        "key_findings": ["<finding>"]
    }},
    "claude_analysis": {{
        "risk_assessment": "<Low|Medium|High>",
        "recommendations": ["<actionable recommendation>"],
        "team_coordination": "<coordination advice>"
    }}
}}"""

    def analyze(self, analysis_input: dict) -> tuple[dict, dict]:
        try:
            message = self._client.messages.create(
                model=self._model,
                max_tokens=2048,
                messages=[{"role": "user", "content": self._build_prompt(analysis_input)}],
            )
        except RateLimitError as e:
            raise ClaudeRateLimitError(str(e)) from e
        except InternalServerError as e:
            raise ClaudeAPIError(str(e)) from e

        content = message.content[0].text
        parsed = json.loads(content)
        return parsed.get("summary", {}), parsed.get("claude_analysis", {})
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
pytest tests/test_claude_service.py -v
```

Expected: 4 passed

- [ ] **Step 5: Commit**

```bash
git add app/services/claude_service.py tests/test_claude_service.py
git commit -m "feat: add Claude service with structured prompt and error mapping"
```

---

## Task 12: Webhook Service + Retry Util

**Files:**
- Create: `app/utils/retry.py`
- Create: `app/services/webhook_service.py`
- Create: `tests/test_webhook_service.py`

- [ ] **Step 1: Write failing tests**

```python
# tests/test_webhook_service.py
import pytest
from unittest.mock import AsyncMock, patch, MagicMock
from app.services.webhook_service import WebhookService
from app.exceptions import WebhookDeliveryError


@pytest.mark.asyncio
async def test_deliver_success():
    mock_response = MagicMock()
    mock_response.status_code = 200

    with patch("app.services.webhook_service.httpx.AsyncClient") as MockClient:
        instance = MockClient.return_value.__aenter__.return_value
        instance.post = AsyncMock(return_value=mock_response)

        svc = WebhookService(timeout_seconds=5)
        result = await svc.deliver("https://example.com/hook", {"job_id": "abc"})

    assert result is True


@pytest.mark.asyncio
async def test_deliver_raises_on_4xx():
    mock_response = MagicMock()
    mock_response.status_code = 400

    with patch("app.services.webhook_service.httpx.AsyncClient") as MockClient:
        instance = MockClient.return_value.__aenter__.return_value
        instance.post = AsyncMock(return_value=mock_response)

        svc = WebhookService(timeout_seconds=5)
        with pytest.raises(WebhookDeliveryError):
            await svc.deliver("https://example.com/hook", {"job_id": "abc"})


@pytest.mark.asyncio
async def test_deliver_raises_on_connection_error():
    import httpx
    with patch("app.services.webhook_service.httpx.AsyncClient") as MockClient:
        instance = MockClient.return_value.__aenter__.return_value
        instance.post = AsyncMock(side_effect=httpx.ConnectError("refused"))

        svc = WebhookService(timeout_seconds=5)
        with pytest.raises(WebhookDeliveryError):
            await svc.deliver("https://example.com/hook", {"job_id": "abc"})
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
pytest tests/test_webhook_service.py -v
```

Expected: `ModuleNotFoundError`

- [ ] **Step 3: Write `app/utils/retry.py`**

```python
import asyncio
import logging
from typing import Awaitable, Callable, TypeVar

T = TypeVar("T")
logger = logging.getLogger(__name__)


async def retry_async(
    fn: Callable[[], Awaitable[T]],
    max_attempts: int,
    base_delay: float = 1.0,
    exceptions: tuple[type[Exception], ...] = (Exception,),
) -> T:
    for attempt in range(max_attempts):
        try:
            return await fn()
        except exceptions as exc:
            if attempt == max_attempts - 1:
                raise
            delay = base_delay * (2**attempt)
            logger.warning(
                "Attempt %d/%d failed: %s. Retrying in %.1fs",
                attempt + 1,
                max_attempts,
                exc,
                delay,
            )
            await asyncio.sleep(delay)
```

- [ ] **Step 4: Write `app/services/webhook_service.py`**

```python
import httpx

from app.exceptions import WebhookDeliveryError


class WebhookService:
    def __init__(self, timeout_seconds: int = 10):
        self._timeout = timeout_seconds

    async def deliver(self, url: str, payload: dict) -> bool:
        try:
            async with httpx.AsyncClient(timeout=self._timeout) as client:
                response = await client.post(url, json=payload)
            if response.status_code >= 400:
                raise WebhookDeliveryError(
                    f"Webhook returned {response.status_code} from {url}"
                )
            return True
        except WebhookDeliveryError:
            raise
        except httpx.HTTPError as e:
            raise WebhookDeliveryError(f"Webhook delivery failed: {e}") from e
```

- [ ] **Step 5: Run tests to verify they pass**

```bash
pytest tests/test_webhook_service.py -v
```

Expected: 3 passed

- [ ] **Step 6: Commit**

```bash
git add app/utils/retry.py app/services/webhook_service.py tests/test_webhook_service.py
git commit -m "feat: add webhook service and async retry utility"
```

---

## Task 13: Celery App

**Files:**
- Create: `app/worker/celery_app.py`

- [ ] **Step 1: Write `app/worker/celery_app.py`**

No separate unit test needed — integration is tested via tasks in Task 14.

```python
from celery import Celery
from celery.signals import worker_ready, worker_shutdown

from app.config import get_settings


def create_celery_app() -> Celery:
    settings = get_settings()
    app = Celery(
        "git_conflict_analyzer",
        broker=settings.REDIS_URL,
        backend=settings.REDIS_URL,
        include=["app.worker.tasks"],
    )
    app.conf.update(
        task_serializer="json",
        accept_content=["json"],
        result_serializer="json",
        timezone="UTC",
        enable_utc=True,
        task_track_started=True,
        task_acks_late=True,
    )
    return app


celery_app = create_celery_app()


@worker_ready.connect
def on_worker_ready(**kwargs):
    from app.worker.scheduler import start_scheduler
    start_scheduler()


@worker_shutdown.connect
def on_worker_shutdown(**kwargs):
    from app.worker.scheduler import scheduler
    if scheduler.running:
        scheduler.shutdown(wait=False)
```

- [ ] **Step 2: Commit**

```bash
git add app/worker/celery_app.py
git commit -m "feat: add Celery app with Redis broker and worker lifecycle hooks"
```

---

## Task 14: APScheduler Nightly Cleanup

**Files:**
- Create: `app/worker/scheduler.py`
- Create: `tests/test_scheduler.py`

- [ ] **Step 1: Write failing tests**

```python
# tests/test_scheduler.py
import asyncio
import uuid
from datetime import datetime, timezone, timedelta
import pytest
from sqlalchemy import select

from app.models.job import Job, JobStatus
from app.models.report import Report


@pytest.mark.asyncio
async def test_cleanup_deletes_expired_jobs(db_session):
    from app.worker.scheduler import _cleanup_expired_jobs_async

    now = datetime.now(timezone.utc)
    expired_job = Job(
        repo_url="https://github.com/owner/repo",
        since=now - timedelta(days=100),
        until=now - timedelta(days=10),
        expires_at=now - timedelta(days=1),  # expired yesterday
    )
    fresh_job = Job(
        repo_url="https://github.com/owner/repo",
        since=now - timedelta(days=10),
        until=now,
        expires_at=now + timedelta(days=29),  # still valid
    )
    db_session.add(expired_job)
    db_session.add(fresh_job)
    await db_session.commit()

    deleted = await _cleanup_expired_jobs_async(db_session)
    assert deleted >= 1

    result = await db_session.execute(select(Job).where(Job.id == expired_job.id))
    assert result.scalar_one_or_none() is None

    result = await db_session.execute(select(Job).where(Job.id == fresh_job.id))
    assert result.scalar_one_or_none() is not None


def test_scheduler_starts_and_has_job():
    from app.worker.scheduler import scheduler, start_scheduler
    if not scheduler.running:
        start_scheduler()
    jobs = scheduler.get_jobs()
    job_ids = [j.id for j in jobs]
    assert "cleanup_expired_jobs" in job_ids
    scheduler.shutdown(wait=False)
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
pytest tests/test_scheduler.py -v
```

Expected: `ModuleNotFoundError: No module named 'app.worker.scheduler'`

- [ ] **Step 3: Write `app/worker/scheduler.py`**

```python
import asyncio
import logging

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from sqlalchemy.ext.asyncio import AsyncSession

logger = logging.getLogger(__name__)

scheduler = BackgroundScheduler(timezone="UTC")


async def _cleanup_expired_jobs_async(session: AsyncSession) -> int:
    from datetime import datetime, timezone
    from sqlalchemy import delete
    from app.models.job import Job

    now = datetime.now(timezone.utc)
    result = await session.execute(delete(Job).where(Job.expires_at < now))
    await session.commit()
    return result.rowcount


def cleanup_expired_jobs() -> None:
    from app.database import AsyncSessionLocal

    async def _run():
        async with AsyncSessionLocal() as session:
            count = await _cleanup_expired_jobs_async(session)
            logger.info("Nightly cleanup: deleted %d expired jobs", count)

    loop = asyncio.new_event_loop()
    try:
        loop.run_until_complete(_run())
    finally:
        loop.close()


def start_scheduler() -> None:
    scheduler.add_job(
        cleanup_expired_jobs,
        trigger=CronTrigger(hour=2, minute=0),
        id="cleanup_expired_jobs",
        replace_existing=True,
    )
    if not scheduler.running:
        scheduler.start()
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
pytest tests/test_scheduler.py -v
```

Expected: 2 passed

- [ ] **Step 5: Commit**

```bash
git add app/worker/scheduler.py tests/test_scheduler.py
git commit -m "feat: add APScheduler nightly TTL cleanup"
```

---

## Task 15: Pipeline Tasks

**Files:**
- Create: `app/worker/tasks.py`
- Create: `tests/test_tasks.py`

- [ ] **Step 1: Write failing tests**

```python
# tests/test_tasks.py
# Tests mock at the _stage_* function level and the _update_job_sync/_mark_failed
# helpers, avoiding the need to wire up a full DB or Redis in unit tests.
import uuid
from datetime import datetime, timezone, timedelta
from unittest.mock import MagicMock, patch
import pytest

from app.exceptions import GitHubRepoNotFoundError, GitHubRateLimitError


def _kwargs(job_id: str, start_stage: str = "fetch_data"):
    now = datetime.now(timezone.utc)
    return {
        "job_id": job_id,
        "repo_url": "https://github.com/owner/repo",
        "since_iso": (now - timedelta(days=90)).isoformat(),
        "until_iso": now.isoformat(),
        "github_token": "fake-token",
        "start_stage": start_stage,
    }


def test_run_pipeline_calls_all_four_stages(monkeypatch):
    from app.worker.tasks import run_pipeline
    from app.worker.celery_app import celery_app

    stage_calls = []

    monkeypatch.setattr("app.worker.tasks._update_job_sync", lambda job_id, **kw: None)
    monkeypatch.setattr("app.worker.tasks._stage_fetch_data",
        lambda *a, **kw: stage_calls.append("fetch_data"))
    monkeypatch.setattr("app.worker.tasks._stage_analyze_conflicts",
        lambda *a, **kw: stage_calls.append("analyze_conflicts"))
    monkeypatch.setattr("app.worker.tasks._stage_call_claude",
        lambda *a, **kw: stage_calls.append("call_claude"))
    monkeypatch.setattr("app.worker.tasks._stage_persist_report",
        lambda *a, **kw: stage_calls.append("persist_report"))

    celery_app.conf.update(task_always_eager=True, task_eager_propagates=True)
    run_pipeline.apply(kwargs=_kwargs(str(uuid.uuid4())))

    assert stage_calls == ["fetch_data", "analyze_conflicts", "call_claude", "persist_report"]


def test_run_pipeline_starts_from_given_stage(monkeypatch):
    from app.worker.tasks import run_pipeline
    from app.worker.celery_app import celery_app

    stage_calls = []

    monkeypatch.setattr("app.worker.tasks._update_job_sync", lambda job_id, **kw: None)
    monkeypatch.setattr("app.worker.tasks._stage_fetch_data",
        lambda *a, **kw: stage_calls.append("fetch_data"))
    monkeypatch.setattr("app.worker.tasks._stage_analyze_conflicts",
        lambda *a, **kw: stage_calls.append("analyze_conflicts"))
    monkeypatch.setattr("app.worker.tasks._stage_call_claude",
        lambda *a, **kw: stage_calls.append("call_claude"))
    monkeypatch.setattr("app.worker.tasks._stage_persist_report",
        lambda *a, **kw: stage_calls.append("persist_report"))

    celery_app.conf.update(task_always_eager=True, task_eager_propagates=True)
    run_pipeline.apply(kwargs=_kwargs(str(uuid.uuid4()), start_stage="call_claude"))

    assert stage_calls == ["call_claude", "persist_report"]
    assert "fetch_data" not in stage_calls


def test_run_pipeline_marks_failed_on_non_retryable_error(monkeypatch):
    from app.worker.tasks import run_pipeline
    from app.worker.celery_app import celery_app

    failed_calls = {}

    monkeypatch.setattr("app.worker.tasks._update_job_sync", lambda job_id, **kw: None)
    monkeypatch.setattr(
        "app.worker.tasks._mark_failed",
        lambda job_id, error_code, error_detail, retryable: failed_calls.update(
            {"error_code": error_code, "retryable": retryable}
        ),
    )
    monkeypatch.setattr(
        "app.worker.tasks._stage_fetch_data",
        lambda *a, **kw: (_ for _ in ()).throw(GitHubRepoNotFoundError("not found")),
    )

    celery_app.conf.update(task_always_eager=True, task_eager_propagates=False)
    run_pipeline.apply(kwargs=_kwargs(str(uuid.uuid4())))

    assert failed_calls["error_code"] == "GITHUB_REPO_NOT_FOUND"
    assert failed_calls["retryable"] is False


def test_run_pipeline_marks_failed_after_exhausting_retries(monkeypatch):
    from app.worker.tasks import run_pipeline
    from app.worker.celery_app import celery_app

    failed_calls = {}
    update_calls = []

    monkeypatch.setattr(
        "app.worker.tasks._update_job_sync",
        lambda job_id, **kw: update_calls.append(kw),
    )
    monkeypatch.setattr(
        "app.worker.tasks._mark_failed",
        lambda job_id, error_code, error_detail, retryable: failed_calls.update(
            {"error_code": error_code, "retryable": retryable}
        ),
    )
    monkeypatch.setattr(
        "app.worker.tasks._stage_fetch_data",
        lambda *a, **kw: (_ for _ in ()).throw(GitHubRateLimitError("rate limit")),
    )
    # MAX_RETRIES=0 so the task fails immediately without retrying
    with patch("app.worker.tasks.get_settings") as mock_settings:
        mock_settings.return_value.MAX_RETRIES = 0
        celery_app.conf.update(task_always_eager=True, task_eager_propagates=False)
        run_pipeline.apply(kwargs=_kwargs(str(uuid.uuid4())))

    assert failed_calls["error_code"] == "GITHUB_RATE_LIMIT"
    assert failed_calls["retryable"] is True
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
pytest tests/test_tasks.py -v
```

Expected: `ModuleNotFoundError: No module named 'app.worker.tasks'`

- [ ] **Step 3: Write `app/worker/tasks.py`**

```python
import asyncio
import logging
import pickle
import uuid
from datetime import datetime

import redis

from app.config import get_settings
from app.exceptions import EXCEPTION_MAP, GitHubRateLimitError, ClaudeRateLimitError, ClaudeAPIError
from app.models.job import JobStatus
from app.worker.celery_app import celery_app

logger = logging.getLogger(__name__)

RETRYABLE_EXCEPTIONS = (GitHubRateLimitError, ClaudeRateLimitError, ClaudeAPIError)

# Countdown (seconds) for retry attempt N: 60 * 2^N
def _backoff(n: int) -> int:
    return 60 * (2**n)


def _run_async(coro):
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(coro)
    finally:
        loop.close()


def _update_job_sync(job_id: str, **kwargs):
    from sqlalchemy import update
    from app.database import AsyncSessionLocal
    from app.models.job import Job

    async def _do():
        async with AsyncSessionLocal() as session:
            await session.execute(
                update(Job).where(Job.id == uuid.UUID(job_id)).values(**kwargs)
            )
            await session.commit()

    _run_async(_do())


def _mark_failed(job_id: str, error_code: str, error_detail: str, retryable: bool):
    _update_job_sync(
        job_id,
        status=JobStatus.FAILED,
        error_code=error_code,
        error_detail=error_detail,
        retryable=retryable,
    )


def _redis_key(job_id: str, suffix: str) -> str:
    return f"job:{job_id}:{suffix}"


def _stage_fetch_data(job_id: str, repo_url: str, since: datetime, until: datetime, github_token: str):
    from app.services.github_service import GitHubService

    settings = get_settings()
    r = redis.from_url(settings.REDIS_URL)

    # Skip if already cached (retry scenario)
    if r.get(_redis_key(job_id, "raw_data")):
        return

    svc = GitHubService(github_token)
    data = _run_async(svc.fetch(repo_url, since, until))
    r.setex(_redis_key(job_id, "raw_data"), 7200, pickle.dumps(data))


def _stage_analyze_conflicts(job_id: str):
    from app.services.conflict_analyzer import analyze

    settings = get_settings()
    r = redis.from_url(settings.REDIS_URL)

    raw = r.get(_redis_key(job_id, "raw_data"))
    if not raw:
        raise RuntimeError(f"No raw data in Redis for job {job_id}")

    repo_data = pickle.loads(raw)
    result = analyze(repo_data)

    r.setex(
        _redis_key(job_id, "analysis"),
        7200,
        pickle.dumps(
            {
                "conflict_hotspots": result.conflict_hotspots,
                "contributor_overlap": result.contributor_overlap,
                "contributor_profiles": result.contributor_profiles,
            }
        ),
    )


def _stage_call_claude(job_id: str):
    from app.services.claude_service import ClaudeService

    settings = get_settings()
    r = redis.from_url(settings.REDIS_URL)

    raw = r.get(_redis_key(job_id, "analysis"))
    if not raw:
        raise RuntimeError(f"No analysis data in Redis for job {job_id}")

    analysis_input = pickle.loads(raw)
    svc = ClaudeService()
    summary, claude_analysis = svc.analyze(analysis_input)

    analysis_input["summary"] = summary
    analysis_input["claude_analysis"] = claude_analysis
    r.setex(_redis_key(job_id, "analysis"), 7200, pickle.dumps(analysis_input))


def _stage_persist_report(job_id: str, webhook_url: str | None):
    from app.database import AsyncSessionLocal
    from app.models.job import Job
    from app.models.report import Report
    from app.services.webhook_service import WebhookService
    from sqlalchemy import select, update

    settings = get_settings()
    r = redis.from_url(settings.REDIS_URL)

    raw = r.get(_redis_key(job_id, "analysis"))
    if not raw:
        raise RuntimeError(f"No analysis data in Redis for job {job_id}")

    data = pickle.loads(raw)

    async def _persist():
        async with AsyncSessionLocal() as session:
            report = Report(
                job_id=uuid.UUID(job_id),
                summary=data.get("summary", {}),
                conflict_hotspots=data.get("conflict_hotspots", []),
                contributor_overlap=data.get("contributor_overlap", {}),
                contributor_profiles=data.get("contributor_profiles", {}),
                claude_analysis=data.get("claude_analysis", {}),
            )
            session.add(report)
            await session.execute(
                update(Job)
                .where(Job.id == uuid.UUID(job_id))
                .values(status=JobStatus.COMPLETED, stage="done")
            )
            await session.commit()

        if webhook_url:
            svc = WebhookService(timeout_seconds=settings.WEBHOOK_TIMEOUT_SECONDS)
            await svc.deliver(
                webhook_url,
                {"job_id": job_id, "status": "completed"},
            )

    _run_async(_persist())

    # cleanup Redis
    r.delete(_redis_key(job_id, "raw_data"), _redis_key(job_id, "analysis"))


STAGES = ["fetch_data", "analyze_conflicts", "call_claude", "persist_report"]


@celery_app.task(
    bind=True,
    name="tasks.run_pipeline",
    max_retries=None,  # controlled manually
)
def run_pipeline(
    self,
    job_id: str,
    repo_url: str,
    since_iso: str,
    until_iso: str,
    github_token: str,
    start_stage: str = "fetch_data",
    webhook_url: str | None = None,
):
    settings = get_settings()
    max_retries = settings.MAX_RETRIES

    since = datetime.fromisoformat(since_iso)
    until = datetime.fromisoformat(until_iso)

    start_idx = STAGES.index(start_stage) if start_stage in STAGES else 0

    for stage in STAGES[start_idx:]:
        _update_job_sync(job_id, stage=stage, status=JobStatus.RUNNING)
        try:
            if stage == "fetch_data":
                _stage_fetch_data(job_id, repo_url, since, until, github_token)
            elif stage == "analyze_conflicts":
                _stage_analyze_conflicts(job_id)
            elif stage == "call_claude":
                _stage_call_claude(job_id)
            elif stage == "persist_report":
                _stage_persist_report(job_id, webhook_url)

        except Exception as exc:
            exc_type = type(exc)
            error_code, retryable = EXCEPTION_MAP.get(exc_type, ("UNKNOWN_ERROR", False))

            if retryable and self.request.retries < max_retries:
                _update_job_sync(
                    job_id,
                    retry_count=self.request.retries + 1,
                    stage=stage,
                )
                raise self.retry(
                    exc=exc,
                    countdown=_backoff(self.request.retries),
                    kwargs={
                        "job_id": job_id,
                        "repo_url": repo_url,
                        "since_iso": since_iso,
                        "until_iso": until_iso,
                        "github_token": github_token,
                        "start_stage": stage,
                        "webhook_url": webhook_url,
                    },
                )

            _mark_failed(job_id, error_code, str(exc), retryable)
            logger.error("Job %s failed at stage %s: %s", job_id, stage, exc)
            return
```

- [ ] **Step 4: Run tests**

```bash
pytest tests/test_tasks.py -v
```

Expected: 2 passed (or partial pass with mocking adjustments — fix any mock wiring issues before continuing)

- [ ] **Step 5: Commit**

```bash
git add app/worker/tasks.py tests/test_tasks.py
git commit -m "feat: add four-stage Celery pipeline with stage-level retry"
```

---

## Task 16: Jobs API Routes

**Files:**
- Modify: `app/api/routes/jobs.py` (replace stub)
- Create: `tests/test_jobs_api.py`

- [ ] **Step 1: Write failing API tests**

```python
# tests/test_jobs_api.py
import uuid
from datetime import datetime, timezone, timedelta
from unittest.mock import MagicMock, patch

import pytest


def _auth_headers():
    return {"X-GitHub-Token": "ghp_test"}


def test_submit_analysis_returns_202(test_client):
    with patch("app.api.routes.jobs.celery_app") as mock_celery:
        mock_task = MagicMock()
        mock_task.id = str(uuid.uuid4())
        mock_celery.send_task.return_value = mock_task

        response = test_client.post(
            "/analyze",
            json={"repo_url": "https://github.com/owner/repo"},
            headers=_auth_headers(),
        )

    assert response.status_code == 202
    body = response.json()
    assert "job_id" in body
    assert body["status"] == "pending"
    assert "expires_at" in body


def test_submit_analysis_returns_401_without_token(test_client):
    response = test_client.post(
        "/analyze",
        json={"repo_url": "https://github.com/owner/repo"},
    )
    assert response.status_code == 401


def test_get_job_returns_404_for_unknown_id(test_client):
    response = test_client.get(f"/jobs/{uuid.uuid4()}")
    assert response.status_code == 404


def test_get_job_returns_pending_status(test_client):
    with patch("app.api.routes.jobs.celery_app") as mock_celery:
        mock_task = MagicMock()
        mock_task.id = str(uuid.uuid4())
        mock_celery.send_task.return_value = mock_task

        create_resp = test_client.post(
            "/analyze",
            json={"repo_url": "https://github.com/owner/repo"},
            headers=_auth_headers(),
        )
    job_id = create_resp.json()["job_id"]

    get_resp = test_client.get(f"/jobs/{job_id}")
    assert get_resp.status_code == 200
    assert get_resp.json()["status"] == "pending"
    assert get_resp.json()["report"] is None


def test_delete_job_returns_204(test_client):
    with patch("app.api.routes.jobs.celery_app") as mock_celery:
        mock_task = MagicMock()
        mock_task.id = str(uuid.uuid4())
        mock_celery.send_task.return_value = mock_task

        create_resp = test_client.post(
            "/analyze",
            json={"repo_url": "https://github.com/owner/repo"},
            headers=_auth_headers(),
        )
    job_id = create_resp.json()["job_id"]

    with patch("app.api.routes.jobs.redis") as mock_redis_module:
        mock_redis_module.from_url.return_value = MagicMock()
        with patch("app.api.routes.jobs.celery_app"):
            del_resp = test_client.delete(f"/jobs/{job_id}")
    assert del_resp.status_code == 204

    get_resp = test_client.get(f"/jobs/{job_id}")
    assert get_resp.status_code == 404


def test_retry_failed_job_returns_200(test_client):
    import asyncio
    from sqlalchemy import update
    from app.models.job import Job, JobStatus

    # Create a job
    with patch("app.api.routes.jobs.celery_app") as mock_celery:
        mock_task = MagicMock()
        mock_task.id = str(uuid.uuid4())
        mock_celery.send_task.return_value = mock_task

        create_resp = test_client.post(
            "/analyze",
            json={"repo_url": "https://github.com/owner/repo"},
            headers=_auth_headers(),
        )
    job_id = create_resp.json()["job_id"]

    # Manually mark as failed via direct DB update
    from app.database import AsyncSessionLocal
    from app import database as db_module

    async def _fail():
        async with db_module.AsyncSessionLocal() as session:
            await session.execute(
                update(Job)
                .where(Job.id == uuid.UUID(job_id))
                .values(
                    status=JobStatus.FAILED,
                    stage="fetch_data",
                    error_code="GITHUB_RATE_LIMIT",
                    retryable=True,
                )
            )
            await session.commit()

    asyncio.get_event_loop().run_until_complete(_fail())

    with patch("app.api.routes.jobs.celery_app") as mock_celery2:
        mock_task2 = MagicMock()
        mock_task2.id = str(uuid.uuid4())
        mock_celery2.send_task.return_value = mock_task2
        mock_celery2.control.revoke = MagicMock()

        retry_resp = test_client.post(
            f"/jobs/{job_id}/retry",
            headers=_auth_headers(),
        )

    assert retry_resp.status_code == 200
    assert retry_resp.json()["status"] == "pending"
    assert retry_resp.json()["retry_count"] == 0


def test_retry_non_failed_job_returns_400(test_client):
    with patch("app.api.routes.jobs.celery_app") as mock_celery:
        mock_task = MagicMock()
        mock_task.id = str(uuid.uuid4())
        mock_celery.send_task.return_value = mock_task

        create_resp = test_client.post(
            "/analyze",
            json={"repo_url": "https://github.com/owner/repo"},
            headers=_auth_headers(),
        )
    job_id = create_resp.json()["job_id"]

    retry_resp = test_client.post(
        f"/jobs/{job_id}/retry",
        headers=_auth_headers(),
    )
    assert retry_resp.status_code == 400
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
pytest tests/test_jobs_api.py -v
```

Expected: failures due to stub `jobs.py` with no routes

- [ ] **Step 3: Replace `app/api/routes/jobs.py` with full implementation**

```python
import uuid
from datetime import datetime, timezone, timedelta
from typing import Optional

import redis
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_db, get_github_token
from app.config import get_settings
from app.models.job import Job, JobStatus
from app.models.report import Report
from app.schemas.job import AnalyzeRequest, JobCreatedResponse, JobResponse
from app.schemas.report import ReportSchema
from app.worker.celery_app import celery_app

router = APIRouter()


def _redis_keys(job_id: str) -> list[str]:
    return [f"job:{job_id}:raw_data", f"job:{job_id}:analysis"]


def _build_job_response(job: Job) -> JobResponse:
    report_data: Optional[ReportSchema] = None
    if job.status == JobStatus.COMPLETED and job.report:
        report_data = ReportSchema(
            summary=job.report.summary,
            conflict_hotspots=job.report.conflict_hotspots,
            contributor_overlap=job.report.contributor_overlap,
            contributor_profiles=job.report.contributor_profiles,
            claude_analysis=job.report.claude_analysis,
        )
    return JobResponse(
        job_id=job.id,
        status=job.status,
        stage=job.stage,
        retry_count=job.retry_count,
        expires_at=job.expires_at,
        error_code=job.error_code,
        error_detail=job.error_detail,
        retryable=job.retryable,
        report=report_data,
    )


@router.post("/analyze", response_model=JobCreatedResponse, status_code=202)
async def submit_analysis(
    request: AnalyzeRequest,
    db: AsyncSession = Depends(get_db),
    github_token: str = Depends(get_github_token),
):
    settings = get_settings()
    now = datetime.now(timezone.utc)
    since = request.since or now - timedelta(days=settings.ANALYSIS_WINDOW_DAYS)
    until = request.until or now
    expires_at = now + timedelta(days=settings.REPORT_TTL_DAYS)

    job = Job(
        repo_url=request.repo_url,
        since=since,
        until=until,
        webhook_url=request.webhook_url,
        expires_at=expires_at,
    )
    db.add(job)
    await db.commit()
    await db.refresh(job)

    task = celery_app.send_task(
        "tasks.run_pipeline",
        kwargs={
            "job_id": str(job.id),
            "repo_url": request.repo_url,
            "since_iso": since.isoformat(),
            "until_iso": until.isoformat(),
            "github_token": github_token,
            "start_stage": "fetch_data",
            "webhook_url": request.webhook_url,
        },
    )

    job.celery_task_id = task.id
    await db.commit()

    return JobCreatedResponse(job_id=job.id, status=job.status, expires_at=job.expires_at)


@router.get("/jobs/{job_id}", response_model=JobResponse)
async def get_job(
    job_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
):
    result = await db.execute(
        select(Job).where(Job.id == job_id)
    )
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    # Eagerly load report if completed
    if job.status == JobStatus.COMPLETED:
        await db.refresh(job, ["report"])

    return _build_job_response(job)


@router.delete("/jobs/{job_id}", status_code=204)
async def delete_job(
    job_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
):
    result = await db.execute(select(Job).where(Job.id == job_id))
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    if job.celery_task_id:
        celery_app.control.revoke(job.celery_task_id, terminate=True)

    settings = get_settings()
    r = redis.from_url(settings.REDIS_URL)
    r.delete(*_redis_keys(str(job_id)))

    await db.delete(job)
    await db.commit()


@router.post("/jobs/{job_id}/retry", response_model=JobResponse)
async def retry_job(
    job_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
    github_token: str = Depends(get_github_token),
):
    result = await db.execute(select(Job).where(Job.id == job_id))
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    if job.status != JobStatus.FAILED:
        raise HTTPException(status_code=400, detail="Only failed jobs can be retried")

    if job.celery_task_id:
        celery_app.control.revoke(job.celery_task_id, terminate=True)

    start_stage = job.stage or "fetch_data"

    await db.execute(
        update(Job)
        .where(Job.id == job_id)
        .values(
            status=JobStatus.PENDING,
            retry_count=0,
            error_code=None,
            error_detail=None,
            retryable=None,
        )
    )
    await db.commit()
    await db.refresh(job)

    task = celery_app.send_task(
        "tasks.run_pipeline",
        kwargs={
            "job_id": str(job.id),
            "repo_url": job.repo_url,
            "since_iso": job.since.isoformat(),
            "until_iso": job.until.isoformat(),
            "github_token": github_token,
            "start_stage": start_stage,
            "webhook_url": job.webhook_url,
        },
    )

    job.celery_task_id = task.id
    await db.commit()
    await db.refresh(job)

    return _build_job_response(job)
```

- [ ] **Step 4: Run all tests**

```bash
pytest tests/test_jobs_api.py -v
```

Expected: 7 passed

- [ ] **Step 5: Run full test suite**

```bash
pytest -v
```

Expected: All tests pass

- [ ] **Step 6: Commit**

```bash
git add app/api/routes/jobs.py tests/test_jobs_api.py
git commit -m "feat: add job submission, polling, delete, and retry endpoints"
```

---

## Task 17: Final Verification

- [ ] **Step 1: Run full test suite and verify all pass**

```bash
pytest -v --tb=short
```

Expected: All tests pass, no failures

- [ ] **Step 2: Verify docker-compose builds without errors**

```bash
docker-compose build
```

Expected: Build completes with no errors

- [ ] **Step 3: Verify Alembic can generate a clean migration**

```bash
DATABASE_URL=postgresql+asyncpg://postgres:postgres@localhost:5432/git_conflict_analyzer \
  alembic check
```

Expected: No migration needed (schema matches models)

- [ ] **Step 4: Commit final state**

```bash
git add .
git commit -m "chore: verify full test suite and build"
```
