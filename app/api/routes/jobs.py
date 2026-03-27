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
