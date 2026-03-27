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
