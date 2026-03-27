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
