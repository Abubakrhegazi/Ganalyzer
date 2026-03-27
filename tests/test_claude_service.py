import json
import pytest
from unittest.mock import MagicMock, patch
from app.services.claude_service import ClaudeService
from app.exceptions import ClaudeRateLimitError, ClaudeAPIError


def _make_analysis_input():
    return {
        "conflict_hotspots": [{"path": "src/main.py", "score": 9.0}],
        "contributor_overlap": {"src/main.py": ["alice", "bob"]},
        "contributor_profiles": {"alice": {"total_commits": 10}},
    }


def test_analyze_returns_summary_and_claude_analysis():
    response_payload = {
        "summary": {
            "overview": "High risk detected",
            "total_hotspot_files": 1,
            "high_risk_files": ["src/main.py"],
            "key_findings": ["alice and bob frequently co-modify main.py"],
        },
        "claude_analysis": {
            "risk_assessment": "High",
            "recommendations": ["Coordinate PRs between alice and bob"],
            "team_coordination": "Use PR reviews",
        },
    }

    mock_message = MagicMock()
    mock_message.content = [MagicMock(text=json.dumps(response_payload))]

    with patch("app.services.claude_service.Anthropic") as MockAnthropic:
        MockAnthropic.return_value.messages.create.return_value = mock_message
        svc = ClaudeService()
        summary, claude_analysis = svc.analyze(_make_analysis_input())

    assert summary["overview"] == "High risk detected"
    assert "recommendations" in claude_analysis


def test_analyze_raises_rate_limit_error():
    from anthropic import RateLimitError
    with patch("app.services.claude_service.Anthropic") as MockAnthropic:
        MockAnthropic.return_value.messages.create.side_effect = RateLimitError(
            message="rate limit", response=MagicMock(status_code=429, headers={}), body={}
        )
        svc = ClaudeService()
        with pytest.raises(ClaudeRateLimitError):
            svc.analyze(_make_analysis_input())


def test_analyze_raises_claude_api_error_on_5xx():
    from anthropic import InternalServerError
    with patch("app.services.claude_service.Anthropic") as MockAnthropic:
        MockAnthropic.return_value.messages.create.side_effect = InternalServerError(
            message="server error", response=MagicMock(status_code=500, headers={}), body={}
        )
        svc = ClaudeService()
        with pytest.raises(ClaudeAPIError):
            svc.analyze(_make_analysis_input())


def test_build_prompt_includes_json_data():
    svc = ClaudeService()
    prompt = svc._build_prompt(_make_analysis_input())
    assert "src/main.py" in prompt
    assert "JSON" in prompt
