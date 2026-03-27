from dataclasses import dataclass, field
from collections import defaultdict
from datetime import timedelta

from app.services.github_service import CommitData, PullRequestData, RepoData

# Scoring constants
B_WEIGHT = 3.0   # merge commit conflict signal
C_WEIGHT = 3.0   # PR co-modification signal
A_WEIGHT = 0.1   # churn overlap weight multiplier
CHURN_WINDOW_DAYS = 7


@dataclass
class AnalysisResult:
    conflict_hotspots: list[dict]
    contributor_overlap: dict[str, list[str]]
    contributor_profiles: dict[str, dict]


def _compute_signal_b(commits: list[CommitData]) -> dict[str, int]:
    """Files touched by merge commits (2+ parents)."""
    counts: dict[str, int] = defaultdict(int)
    for c in commits:
        if len(c.parent_shas) >= 2:
            for f in c.files_changed:
                counts[f] += 1
    return dict(counts)


def _compute_signal_c(
    merged_prs: list[PullRequestData],
    open_prs: list[PullRequestData],
) -> dict[str, int]:
    """Files in both a merged PR and an open PR that was open at merge time."""
    counts: dict[str, int] = defaultdict(int)
    for merged in merged_prs:
        if not merged.merged_at:
            continue
        merged_files = set(merged.files_changed)
        for open_pr in open_prs:
            if open_pr.created_at <= merged.merged_at:
                for f in merged_files & set(open_pr.files_changed):
                    counts[f] += 1
    return dict(counts)


def _compute_signal_a(commits: list[CommitData]) -> dict[str, int]:
    """Files touched by multiple contributors within CHURN_WINDOW_DAYS."""
    counts: dict[str, int] = defaultdict(int)
    sorted_commits = sorted(commits, key=lambda c: c.committed_at)
    for i, base in enumerate(sorted_commits):
        window_end = base.committed_at + timedelta(days=CHURN_WINDOW_DAYS)
        base_files = set(base.files_changed)
        for j in range(i + 1, len(sorted_commits)):
            other = sorted_commits[j]
            if other.committed_at > window_end:
                break
            if other.author_login != base.author_login:
                for f in base_files & set(other.files_changed):
                    counts[f] += 1
    return dict(counts)


def analyze(data: RepoData) -> AnalysisResult:
    signal_b = _compute_signal_b(data.commits)
    signal_c = _compute_signal_c(data.merged_prs, data.open_prs)
    signal_a = _compute_signal_a(data.commits)

    all_files = set(signal_b) | set(signal_c) | set(signal_a)

    # contributor map: file -> list of distinct authors
    contributor_overlap: dict[str, list[str]] = {}
    for path in all_files:
        authors = list({c.author_login for c in data.commits if path in c.files_changed})
        contributor_overlap[path] = authors

    hotspots: list[dict] = []
    for path in all_files:
        b = signal_b.get(path, 0)
        c = signal_c.get(path, 0)
        a = signal_a.get(path, 0)
        score = round((b * B_WEIGHT + c * C_WEIGHT) * (1 + a * A_WEIGHT), 2)
        hotspots.append(
            {
                "path": path,
                "score": score,
                "merge_conflict_count": b,
                "pr_overlap_count": c,
                "churn_overlap_count": a,
                "contributors": contributor_overlap.get(path, []),
            }
        )

    hotspots.sort(key=lambda h: h["score"], reverse=True)

    # contributor profiles
    all_authors = {c.author_login for c in data.commits}
    hotspot_threshold = hotspots[0]["score"] * 0.3 if hotspots else 0
    contributor_profiles: dict[str, dict] = {}

    for login in all_authors:
        author_commits = [c for c in data.commits if c.author_login == login]
        author_files = {f for c in author_commits for f in c.files_changed}
        hotspot_files = [
            h["path"]
            for h in hotspots
            if h["score"] >= hotspot_threshold and login in h["contributors"]
        ]
        overlap_events = sum(
            1 for path, authors in contributor_overlap.items()
            if login in authors and (signal_b.get(path, 0) > 0 or signal_c.get(path, 0) > 0)
        )
        contributor_profiles[login] = {
            "total_commits": len(author_commits),
            "files_touched": len(author_files),
            "hotspot_files": hotspot_files,
            "overlap_events": overlap_events,
        }

    return AnalysisResult(
        conflict_hotspots=hotspots,
        contributor_overlap=contributor_overlap,
        contributor_profiles=contributor_profiles,
    )
