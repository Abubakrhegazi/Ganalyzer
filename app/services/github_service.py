import asyncio
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

from github import Github
from github.GithubException import (
    BadCredentialsException,
    RateLimitExceededException,
    UnknownObjectException,
)

from app.exceptions import (
    GitHubAuthFailedError,
    GitHubRateLimitError,
    GitHubRepoNotFoundError,
)


def _parse_repo_path(repo_url: str) -> str:
    parts = repo_url.rstrip("/").split("/")
    return f"{parts[-2]}/{parts[-1]}"


@dataclass
class CommitData:
    sha: str
    message: str
    author_login: str
    committed_at: datetime
    parent_shas: list[str] = field(default_factory=list)
    files_changed: list[str] = field(default_factory=list)


@dataclass
class PullRequestData:
    number: int
    title: str
    state: str
    created_at: datetime
    merged_at: Optional[datetime]
    files_changed: list[str] = field(default_factory=list)
    author_login: str = ""


@dataclass
class RepoData:
    commits: list[CommitData]
    merged_prs: list[PullRequestData]
    open_prs: list[PullRequestData]


class GitHubService:
    def __init__(self, token: str):
        self._client = Github(token)

    def _fetch_sync(self, repo_url: str, since: datetime, until: datetime) -> RepoData:
        repo_path = _parse_repo_path(repo_url)
        try:
            repo = self._client.get_repo(repo_path)
        except UnknownObjectException:
            raise GitHubRepoNotFoundError(f"Repository '{repo_path}' not found")
        except RateLimitExceededException as e:
            raise GitHubRateLimitError(str(e))
        except BadCredentialsException as e:
            raise GitHubAuthFailedError(str(e))

        commits: list[CommitData] = []
        try:
            for c in repo.get_commits(since=since, until=until):
                commits.append(
                    CommitData(
                        sha=c.sha,
                        message=c.commit.message,
                        author_login=c.author.login if c.author else "unknown",
                        committed_at=c.commit.author.date,
                        parent_shas=[p.sha for p in c.parents],
                        files_changed=[f.filename for f in c.files],
                    )
                )
        except RateLimitExceededException as e:
            raise GitHubRateLimitError(str(e))

        merged_prs: list[PullRequestData] = []
        open_prs: list[PullRequestData] = []
        try:
            for pr in repo.get_pulls(state="all", sort="updated", direction="desc"):
                if pr.created_at < since:
                    break
                files = [f.filename for f in pr.get_files()]
                pr_data = PullRequestData(
                    number=pr.number,
                    title=pr.title,
                    state=pr.state,
                    created_at=pr.created_at,
                    merged_at=pr.merged_at,
                    files_changed=files,
                    author_login=pr.user.login if pr.user else "unknown",
                )
                if pr.merged_at:
                    merged_prs.append(pr_data)
                elif pr.state == "open":
                    open_prs.append(pr_data)
        except RateLimitExceededException as e:
            raise GitHubRateLimitError(str(e))

        return RepoData(commits=commits, merged_prs=merged_prs, open_prs=open_prs)

    async def fetch(self, repo_url: str, since: datetime, until: datetime) -> RepoData:
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, self._fetch_sync, repo_url, since, until)
