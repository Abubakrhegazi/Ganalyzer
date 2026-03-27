import uuid
from datetime import datetime, timezone

from sqlalchemy import DateTime, ForeignKey
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database import Base


class Report(Base):
    __tablename__ = "reports"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    job_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("jobs.id", ondelete="CASCADE"),
        unique=True,
        nullable=False,
    )
    summary: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    conflict_hotspots: Mapped[list] = mapped_column(JSONB, nullable=False, default=list)
    contributor_overlap: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    contributor_profiles: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    claude_analysis: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(timezone.utc),
        nullable=False,
    )

    job: Mapped["Job"] = relationship("Job", back_populates="report")  # noqa: F821
