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
