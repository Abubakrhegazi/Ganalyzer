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
