from typing import AsyncGenerator, Optional

from fastapi import Header, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

import app.database as _db
from app.config import get_settings


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    # Access AsyncSessionLocal through the module so we always get the
    # initialized value set by init_db() in the lifespan, not the None
    # that would be captured by a top-level `from app.database import` import.
    async with _db.AsyncSessionLocal() as session:
        yield session


async def get_github_token(
    x_github_token: Optional[str] = Header(default=None, alias="X-GitHub-Token"),
) -> str:
    settings = get_settings()
    token = x_github_token or settings.GITHUB_TOKEN
    if not token:
        raise HTTPException(
            status_code=401,
            detail="GitHub token required. Supply X-GitHub-Token header or set GITHUB_TOKEN env var.",
        )
    return token
