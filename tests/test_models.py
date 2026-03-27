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
