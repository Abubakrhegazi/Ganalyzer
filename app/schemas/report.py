from pydantic import BaseModel


class ReportSchema(BaseModel):
    summary: dict
    conflict_hotspots: list
    contributor_overlap: dict
    contributor_profiles: dict
    claude_analysis: dict
