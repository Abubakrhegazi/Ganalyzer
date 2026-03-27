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
