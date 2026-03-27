class GitHubRepoNotFoundError(Exception):
    """Repository does not exist or is not accessible."""


class GitHubAuthFailedError(Exception):
    """GitHub token is invalid or lacks required permissions."""


class GitHubRateLimitError(Exception):
    """GitHub API rate limit exceeded."""


class ClaudeRateLimitError(Exception):
    """Anthropic API rate limit exceeded."""


class ClaudeAPIError(Exception):
    """Anthropic API returned a 5xx error."""


class AnalysisError(Exception):
    """Unexpected error in conflict scoring logic."""


class WebhookDeliveryError(Exception):
    """Webhook endpoint was unreachable or returned an error."""


# Maps exception types to (error_code, retryable)
EXCEPTION_MAP: dict[type[Exception], tuple[str, bool]] = {
    GitHubRepoNotFoundError: ("GITHUB_REPO_NOT_FOUND", False),
    GitHubAuthFailedError: ("GITHUB_AUTH_FAILED", False),
    GitHubRateLimitError: ("GITHUB_RATE_LIMIT", True),
    ClaudeRateLimitError: ("CLAUDE_RATE_LIMIT", True),
    ClaudeAPIError: ("CLAUDE_API_ERROR", True),
    AnalysisError: ("ANALYSIS_ERROR", False),
    WebhookDeliveryError: ("WEBHOOK_DELIVERY_FAILED", True),
}
