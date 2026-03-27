import pytest
from pydantic import ValidationError


def test_default_analysis_window_days(monkeypatch):
    monkeypatch.delenv("ANALYSIS_WINDOW_DAYS", raising=False)
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://x:x@localhost/test")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test")
    from importlib import reload
    import app.config as cfg_module
    reload(cfg_module)
    s = cfg_module.Settings()
    assert s.ANALYSIS_WINDOW_DAYS == 90


def test_default_report_ttl(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://x:x@localhost/test")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test")
    monkeypatch.delenv("REPORT_TTL_DAYS", raising=False)
    from importlib import reload
    import app.config as cfg_module
    reload(cfg_module)
    s = cfg_module.Settings()
    assert s.REPORT_TTL_DAYS == 30


def test_default_max_retries(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://x:x@localhost/test")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test")
    monkeypatch.delenv("MAX_RETRIES", raising=False)
    from importlib import reload
    import app.config as cfg_module
    reload(cfg_module)
    s = cfg_module.Settings()
    assert s.MAX_RETRIES == 3


def test_default_claude_model(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://x:x@localhost/test")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test")
    monkeypatch.delenv("CLAUDE_MODEL", raising=False)
    from importlib import reload
    import app.config as cfg_module
    reload(cfg_module)
    s = cfg_module.Settings()
    assert s.CLAUDE_MODEL == "claude-sonnet-4-6"


def test_env_override(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://x:x@localhost/test")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test")
    monkeypatch.setenv("MAX_RETRIES", "5")
    from importlib import reload
    import app.config as cfg_module
    reload(cfg_module)
    s = cfg_module.Settings()
    assert s.MAX_RETRIES == 5
