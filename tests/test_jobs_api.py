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
