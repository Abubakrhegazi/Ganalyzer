import pytest
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch, PropertyMock
from app.services.github_service import GitHubService, RepoData, CommitData, PullRequestData
from app.exceptions import GitHubRepoNotFoundError, GitHubRateLimitError, GitHubAuthFailedError


def _make_mock_commit(sha, message, author_login, date, parents, files):
    c = MagicMock()
    c.sha = sha
    c.commit.message = message
    c.commit.author.date = date
    c.author.login = author_login
    c.parents = [MagicMock(sha=p) for p in parents]
    c.files = [MagicMock(filename=f) for f in files]
    return c


def _make_mock_pr(number, title, state, created_at, merged_at, files, author):
    pr = MagicMock()
    pr.number = number
    pr.title = title
    pr.state = state
    pr.created_at = created_at
    pr.merged_at = merged_at
    pr.user.login = author
    pr.get_files.return_value = [MagicMock(filename=f) for f in files]
    return pr


@pytest.mark.asyncio
async def test_fetch_returns_repo_data():
    since = datetime(2024, 1, 1, tzinfo=timezone.utc)
    until = datetime(2024, 12, 31, tzinfo=timezone.utc)

    mock_commit = _make_mock_commit(
        "abc123", "fix: bug", "alice",
        datetime(2024, 6, 1, tzinfo=timezone.utc),
        [], ["src/main.py"]
    )
    mock_pr = _make_mock_pr(
        1, "PR 1", "closed",
        datetime(2024, 5, 1, tzinfo=timezone.utc),
        datetime(2024, 5, 15, tzinfo=timezone.utc),
        ["src/main.py"], "bob"
    )

    with patch("app.services.github_service.Github") as MockGithub:
        mock_repo = MagicMock()
        MockGithub.return_value.get_repo.return_value = mock_repo
        mock_repo.get_commits.return_value = [mock_commit]
        mock_repo.get_pulls.return_value = [mock_pr]

        svc = GitHubService("fake-token")
        result = await svc.fetch("https://github.com/owner/repo", since, until)

    assert isinstance(result, RepoData)
    assert len(result.commits) == 1
    assert result.commits[0].sha == "abc123"
    assert result.commits[0].author_login == "alice"
    assert "src/main.py" in result.commits[0].files_changed
    assert len(result.merged_prs) == 1
    assert result.merged_prs[0].number == 1


@pytest.mark.asyncio
async def test_fetch_raises_repo_not_found():
    from github.GithubException import UnknownObjectException
    with patch("app.services.github_service.Github") as MockGithub:
        MockGithub.return_value.get_repo.side_effect = UnknownObjectException(
            404, {"message": "Not Found"}, {}
        )
        svc = GitHubService("fake-token")
        with pytest.raises(GitHubRepoNotFoundError):
            await svc.fetch("https://github.com/owner/repo",
                            datetime(2024, 1, 1, tzinfo=timezone.utc),
                            datetime(2024, 12, 31, tzinfo=timezone.utc))


@pytest.mark.asyncio
async def test_fetch_raises_rate_limit():
    from github.GithubException import RateLimitExceededException
    with patch("app.services.github_service.Github") as MockGithub:
        MockGithub.return_value.get_repo.side_effect = RateLimitExceededException(
            403, {"message": "rate limit"}, {}
        )
        svc = GitHubService("fake-token")
        with pytest.raises(GitHubRateLimitError):
            await svc.fetch("https://github.com/owner/repo",
                            datetime(2024, 1, 1, tzinfo=timezone.utc),
                            datetime(2024, 12, 31, tzinfo=timezone.utc))


def test_parse_repo_owner_repo():
    from app.services.github_service import _parse_repo_path
    assert _parse_repo_path("https://github.com/owner/repo") == "owner/repo"
    assert _parse_repo_path("https://github.com/owner/repo/") == "owner/repo"
