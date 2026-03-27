import uuid
from datetime import datetime
from typing import Optional

from pydantic import BaseModel

from app.models.job import JobStatus
from app.schemas.report import ReportSchema


class AnalyzeRequest(BaseModel):
    repo_url: str
    since: Optional[datetime] = None
    until: Optional[datetime] = None
    webhook_url: Optional[str] = None


class JobCreatedResponse(BaseModel):
    job_id: uuid.UUID
    status: JobStatus
    expires_at: datetime


class JobResponse(BaseModel):
    job_id: uuid.UUID
    status: JobStatus
    stage: Optional[str] = None
    retry_count: int
    expires_at: datetime
    error_code: Optional[str] = None
    error_detail: Optional[str] = None
    retryable: Optional[bool] = None
    report: Optional[ReportSchema] = None

    model_config = {"from_attributes": True}
