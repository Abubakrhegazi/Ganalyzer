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
