from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    pass


def _make_engine(url: str):
    return create_async_engine(url, echo=False, pool_pre_ping=True)


# Lazily initialized; call init_db(url) from lifespan or tests
engine = None
AsyncSessionLocal = None


def init_db(url: str):
    global engine, AsyncSessionLocal
    engine = _make_engine(url)
    AsyncSessionLocal = async_sessionmaker(
        engine, expire_on_commit=False, class_=AsyncSession
    )
