import pytest
from fastapi import HTTPException
from unittest.mock import patch


@pytest.mark.asyncio
async def test_get_github_token_from_header():
    from app.api.deps import get_github_token
    token = await get_github_token(x_github_token="ghp_header_token")
    assert token == "ghp_header_token"


@pytest.mark.asyncio
async def test_get_github_token_falls_back_to_env(monkeypatch):
    from app.api.deps import get_github_token
    from app import config as cfg
    with patch.object(cfg.get_settings(), "GITHUB_TOKEN", "ghp_env_token"):
        token = await get_github_token(x_github_token=None)
        assert token == "ghp_env_token"


@pytest.mark.asyncio
async def test_get_github_token_raises_401_when_missing():
    from app.api.deps import get_github_token
    from app import config as cfg
    with patch.object(cfg.get_settings(), "GITHUB_TOKEN", ""):
        with pytest.raises(HTTPException) as exc_info:
            await get_github_token(x_github_token=None)
        assert exc_info.value.status_code == 401
