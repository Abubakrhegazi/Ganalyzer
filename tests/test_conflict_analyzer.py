from datetime import datetime, timezone, timedelta
from app.services.github_service import RepoData, CommitData, PullRequestData
from app.services.conflict_analyzer import analyze, _compute_signal_b, _compute_signal_c, _compute_signal_a


def _dt(days_ago: int) -> datetime:
    return datetime.now(timezone.utc) - timedelta(days=days_ago)


def test_signal_b_counts_merge_commits():
    commits = [
        CommitData("a1", "merge", "alice", _dt(5), ["p1", "p2"], ["src/foo.py"]),
        CommitData("a2", "feat", "alice", _dt(4), ["a1"], ["src/foo.py"]),
    ]
    result = _compute_signal_b(commits)
    assert result.get("src/foo.py") == 1


def test_signal_b_ignores_non_merge_commits():
    commits = [
        CommitData("a1", "feat", "alice", _dt(5), ["parent"], ["src/bar.py"]),
    ]
    result = _compute_signal_b(commits)
    assert "src/bar.py" not in result


def test_signal_c_counts_pr_co_modification():
    merged = [
        PullRequestData(1, "PR1", "closed", _dt(10), _dt(5), ["src/foo.py"], "alice"),
    ]
    open_prs = [
        PullRequestData(2, "PR2", "open", _dt(8), None, ["src/foo.py"], "bob"),
    ]
    result = _compute_signal_c(merged, open_prs)
    assert result.get("src/foo.py") == 1


def test_signal_c_no_overlap_different_files():
    merged = [
        PullRequestData(1, "PR1", "closed", _dt(10), _dt(5), ["src/foo.py"], "alice"),
    ]
    open_prs = [
        PullRequestData(2, "PR2", "open", _dt(8), None, ["src/bar.py"], "bob"),
    ]
    result = _compute_signal_c(merged, open_prs)
    assert "src/foo.py" not in result


def test_signal_a_counts_churn_overlap():
    commits = [
        CommitData("a1", "feat", "alice", _dt(5), [], ["src/foo.py"]),
        CommitData("a2", "feat", "bob", _dt(4), [], ["src/foo.py"]),  # within 7-day window
    ]
    result = _compute_signal_a(commits)
    assert result.get("src/foo.py", 0) >= 1


def test_analyze_returns_sorted_hotspots():
    commits = [
        CommitData("m1", "merge", "alice", _dt(5), ["p1", "p2"], ["src/hot.py"]),
        CommitData("m2", "merge", "bob", _dt(4), ["p3", "p4"], ["src/hot.py"]),
        CommitData("a1", "feat", "charlie", _dt(3), ["m2"], ["src/cold.py"]),
    ]
    merged = [
        PullRequestData(1, "PR1", "closed", _dt(10), _dt(5), ["src/hot.py"], "alice"),
    ]
    open_prs = [
        PullRequestData(2, "PR2", "open", _dt(8), None, ["src/hot.py"], "bob"),
    ]
    data = RepoData(commits=commits, merged_prs=merged, open_prs=open_prs)
    result = analyze(data)

    assert len(result.conflict_hotspots) >= 1
    assert result.conflict_hotspots[0]["path"] == "src/hot.py"
    assert result.conflict_hotspots[0]["score"] > 0
    assert "contributor_overlap" in result.__dict__
    assert "contributor_profiles" in result.__dict__


def test_analyze_contributor_profiles_include_all_authors():
    commits = [
        CommitData("a1", "feat", "alice", _dt(3), [], ["src/foo.py"]),
        CommitData("a2", "feat", "bob", _dt(2), [], ["src/foo.py"]),
    ]
    data = RepoData(commits=commits, merged_prs=[], open_prs=[])
    result = analyze(data)
    assert "alice" in result.contributor_profiles
    assert "bob" in result.contributor_profiles


def test_analyze_empty_repo():
    data = RepoData(commits=[], merged_prs=[], open_prs=[])
    result = analyze(data)
    assert result.conflict_hotspots == []
    assert result.contributor_overlap == {}
    assert result.contributor_profiles == {}
