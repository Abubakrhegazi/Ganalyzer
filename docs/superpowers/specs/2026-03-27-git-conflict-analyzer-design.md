# git-conflict-analyzer — Design Spec
**Date:** 2026-03-27
**Status:** Approved

---

## Overview

A FastAPI service that accepts a GitHub repository URL, fetches commit history, PR data, and contributor activity via PyGitHub, scores files for conflict risk, sends the context to the Claude API for analysis, and returns a structured JSON report. Jobs execute asynchronously via Celery + Redis with status polling and optional webhook delivery.

---

## 1. Project Structure

```
git-conflict-analyzer/
├── app/
│   ├── main.py                  # FastAPI app factory, lifespan hooks
│   ├── config.py                # Pydantic Settings (env vars)
│   ├── database.py              # SQLAlchemy async engine + session factory
│   ├── models/
│   │   ├── job.py               # Job ORM model
│   │   └── report.py            # Report ORM model
│   ├── schemas/
│   │   ├── job.py               # Pydantic request/response schemas
│   │   └── report.py            # Report section schemas
│   ├── api/
│   │   ├── routes/
│   │   │   ├── jobs.py          # POST /analyze, GET/DELETE /jobs/{id}, POST /jobs/{id}/retry
│   │   │   └── health.py        # GET /health
│   │   └── deps.py              # GitHub token resolution, DB session dep
│   ├── services/
│   │   ├── github_service.py    # PyGitHub wrapper: commits, PRs, contributors
│   │   ├── conflict_analyzer.py # Signal scoring: hotspots, overlap, profiles
│   │   ├── claude_service.py    # Claude API client, prompt builder
│   │   └── webhook_service.py   # Webhook delivery with retry
│   ├── worker/
│   │   ├── celery_app.py        # Celery app + Redis broker config
│   │   ├── tasks.py             # Pipeline task chain (stages)
│   │   └── scheduler.py         # APScheduler: nightly TTL cleanup
│   └── utils/
│       └── retry.py             # Exponential backoff helper
├── alembic/                     # DB migrations
├── tests/
├── .env.example
├── docker-compose.yml           # FastAPI + Celery worker + Redis + PostgreSQL
├── Dockerfile
└── pyproject.toml
```

---

## 2. Data Model

### `jobs` table

| Column | Type | Notes |
|---|---|---|
| `id` | UUID PK | |
| `repo_url` | TEXT | Submitted GitHub repo URL |
| `status` | ENUM | `pending`, `running`, `completed`, `failed` |
| `stage` | TEXT | Current pipeline stage name; `null` until Celery picks up the job |
| `since` | TIMESTAMP | Analysis window start |
| `until` | TIMESTAMP | Analysis window end |
| `retry_count` | INT | Total retry attempts in current run; resets to 0 on manual retry |
| `error_code` | TEXT | Nullable; structured error code |
| `error_detail` | TEXT | Nullable; human-readable detail |
| `retryable` | BOOL | Nullable; whether client may retry |
| `webhook_url` | TEXT | Nullable; delivery target on completion |
| `celery_task_id` | TEXT | For task revocation on manual retry |
| `created_at` | TIMESTAMP | |
| `expires_at` | TIMESTAMP | `created_at + REPORT_TTL_DAYS` |

### `reports` table

| Column | Type | Notes |
|---|---|---|
| `id` | UUID PK | |
| `job_id` | UUID FK → jobs | One-to-one |
| `summary` | JSONB | High-level findings |
| `conflict_hotspots` | JSONB | Scored file list |
| `contributor_overlap` | JSONB | Per-file contributor intersection |
| `contributor_profiles` | JSONB | Per-contributor risk summary |
| `claude_analysis` | JSONB | Raw Claude narrative + recommendations |
| `created_at` | TIMESTAMP | |

---

## 3. API Surface

| Method | Path | Description |
|---|---|---|
| `POST` | `/analyze` | Submit repo, returns `job_id` |
| `GET` | `/jobs/{job_id}` | Poll status; report inlined when `completed` |
| `DELETE` | `/jobs/{job_id}` | Manual deletion |
| `POST` | `/jobs/{job_id}/retry` | Manual retry of a `failed` job |
| `GET` | `/health` | Liveness check |

### `POST /analyze` — Request Body
```json
{
  "repo_url": "https://github.com/owner/repo",
  "since": "2024-01-01T00:00:00Z",
  "until": "2025-01-01T00:00:00Z",
  "webhook_url": "https://yourserver.com/hook"
}
```
- `since` / `until` optional; server defaults to `NOW() - ANALYSIS_WINDOW_DAYS`.
- GitHub token resolved from `X-GitHub-Token` header first, then `GITHUB_TOKEN` env var; 401 if neither present.

### `GET /jobs/{job_id}` — Response (completed)
```json
{
  "job_id": "uuid",
  "status": "completed",
  "stage": "done",
  "retry_count": 0,
  "expires_at": "2026-04-26T00:00:00Z",
  "report": {
    "summary": {},
    "conflict_hotspots": [],
    "contributor_overlap": {},
    "contributor_profiles": {},
    "claude_analysis": {}
  }
}
```

### `GET /jobs/{job_id}` — Response (failed)
```json
{
  "job_id": "uuid",
  "status": "failed",
  "stage": "fetch_data",
  "retry_count": 3,
  "expires_at": "2026-04-26T00:00:00Z",
  "error_code": "GITHUB_RATE_LIMIT",
  "error_detail": "API rate limit exceeded for token ending in ...abc",
  "retryable": true,
  "report": null
}
```

---

## 4. Pipeline & Worker

### Stages (Celery chain)

1. **`fetch_data`** — PyGitHub fetches commits, merged PRs, open PRs, contributor activity for the date window. Raw data cached in Redis keyed by `job_id` to avoid re-fetching on stage-level retry. Redis key is deleted after `persist_report` completes or on job deletion.
2. **`analyze_conflicts`** — Scores files using the signal hierarchy:
   - **Primary signals:** merge commit conflict records (B) + PR co-modification overlap (C)
   - **Supporting weight:** churn overlap — files modified by multiple contributors in short windows (A)
   - Produces `conflict_hotspots`, `contributor_overlap`, `contributor_profiles`.
3. **`call_claude`** — Builds structured prompt from stage 2 output, calls Claude API (`CLAUDE_MODEL`), parses response into `claude_analysis` and `summary`.
4. **`persist_report`** — Writes full report to PostgreSQL, marks job `completed`, fires webhook if `webhook_url` is set.

### Retry Behavior

- Each stage uses `autoretry_for` with exponential backoff.
- Max attempts: `MAX_RETRIES` (default 3) per stage — not full pipeline restarts.
- Each retry increments `jobs.retry_count` and updates `jobs.stage`.
- On exhaustion: job marked `failed` with `error_code`, `error_detail`, `retryable`.
- `POST /jobs/{job_id}/retry`: revokes current Celery task, resets `retry_count` to 0, re-queues from last failed stage.

### Nightly Cleanup

APScheduler runs inside the Celery worker process. Nightly job hard-deletes rows from `jobs` where `expires_at < NOW()` (report cascades via FK).

---

## 5. Configuration

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | required | PostgreSQL async URL (`postgresql+asyncpg://...`) |
| `REDIS_URL` | required | Celery broker and result backend |
| `GITHUB_TOKEN` | required if no header | Fallback GitHub PAT |
| `ANTHROPIC_API_KEY` | required | Claude API key |
| `CLAUDE_MODEL` | `claude-sonnet-4-6` | Model ID |
| `ANALYSIS_WINDOW_DAYS` | `90` | Default history window in days |
| `REPORT_TTL_DAYS` | `30` | Job/report retention in days |
| `MAX_RETRIES` | `3` | Per-stage Celery retry limit |
| `WEBHOOK_TIMEOUT_SECONDS` | `10` | Webhook HTTP delivery timeout |

---

## 6. Structured Error Codes

| Code | Retryable | Trigger |
|---|---|---|
| `GITHUB_REPO_NOT_FOUND` | false | 404 from PyGitHub |
| `GITHUB_RATE_LIMIT` | true | 403/429 from GitHub API |
| `GITHUB_AUTH_FAILED` | false | Invalid or missing token |
| `CLAUDE_RATE_LIMIT` | true | 429 from Anthropic API |
| `CLAUDE_API_ERROR` | true | 5xx from Anthropic API |
| `ANALYSIS_ERROR` | false | Bug in conflict scoring logic |
| `WEBHOOK_DELIVERY_FAILED` | true | Webhook endpoint unreachable |
| `UNKNOWN_ERROR` | false | Uncategorized exception |

---

## 7. Testing Strategy

- **Unit tests:** `conflict_analyzer.py` signal scoring logic with fixture data; schema validation.
- **Integration tests:** `github_service.py` against a mocked PyGitHub; `claude_service.py` against a mocked Anthropic client.
- **Worker tests:** Celery tasks in `CELERY_TASK_ALWAYS_EAGER=True` mode against a test PostgreSQL DB.
- **API tests:** FastAPI `TestClient` for all endpoints including error paths.
