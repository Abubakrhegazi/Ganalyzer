import json

from anthropic import Anthropic, InternalServerError, RateLimitError

from app.config import get_settings
from app.exceptions import ClaudeAPIError, ClaudeRateLimitError


class ClaudeService:
    def __init__(self):
        settings = get_settings()
        self._client = Anthropic(api_key=settings.ANTHROPIC_API_KEY)
        self._model = settings.CLAUDE_MODEL

    def _build_prompt(self, analysis_input: dict) -> str:
        return f"""You are analyzing a GitHub repository for merge conflict risk.

Given the conflict analysis data below, provide:
1. An executive summary of conflict risk
2. Key risk areas and actionable recommendations
3. Team coordination suggestions

Analysis data:
{json.dumps(analysis_input, indent=2)}

Respond ONLY with valid JSON in this exact shape:
{{
    "summary": {{
        "overview": "<2-3 sentence summary>",
        "total_hotspot_files": <int>,
        "high_risk_files": ["<path>"],
        "key_findings": ["<finding>"]
    }},
    "claude_analysis": {{
        "risk_assessment": "<Low|Medium|High>",
        "recommendations": ["<actionable recommendation>"],
        "team_coordination": "<coordination advice>"
    }}
}}"""

    def analyze(self, analysis_input: dict) -> tuple[dict, dict]:
        try:
            message = self._client.messages.create(
                model=self._model,
                max_tokens=2048,
                messages=[{"role": "user", "content": self._build_prompt(analysis_input)}],
            )
        except RateLimitError as e:
            raise ClaudeRateLimitError(str(e)) from e
        except InternalServerError as e:
            raise ClaudeAPIError(str(e)) from e

        content = message.content[0].text
        parsed = json.loads(content)
        return parsed.get("summary", {}), parsed.get("claude_analysis", {})
