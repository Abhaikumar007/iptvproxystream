"""Async SQLAlchemy database setup.

All models inherit from `Base`. The engine is created lazily and shared
across requests via `get_db()` dependency injection.

Schema is intentionally minimal in Phase 1 — concrete models (Provider,
UnifiedChannel, ChannelSource, HealthScore, FailoverLog, VodItem, Series,
EpgSource, User) are added in later phases as their features land.
"""
from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from sqlalchemy import MetaData
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

from config import settings

# Conventional naming so migrations (later) stay readable.
NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING_CONVENTION)


# --- Engine + sessionmaker (lazy) -----------------------------------------
_engine: AsyncEngine | None = None
_sessionmaker: async_sessionmaker[AsyncSession] | None = None


def get_engine() -> AsyncEngine:
    global _engine
    if _engine is None:
        _engine = create_async_engine(
            settings.effective_database_url,
            echo=False,
            future=True,
            # SQLite needs this for async + multi-statement
            connect_args={"check_same_thread": False}
            if settings.effective_database_url.startswith("sqlite")
            else {},
            pool_pre_ping=True,
        )
    return _engine


def get_sessionmaker() -> async_sessionmaker[AsyncSession]:
    global _sessionmaker
    if _sessionmaker is None:
        _sessionmaker = async_sessionmaker(
            bind=get_engine(),
            class_=AsyncSession,
            expire_on_commit=False,
            autoflush=False,
        )
    return _sessionmaker


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """FastAPI dependency that yields a session and auto-rolls back on error."""
    session = get_sessionmaker()()
    try:
        yield session
    except Exception:
        await session.rollback()
        raise
    finally:
        await session.close()


@asynccontextmanager
async def db_context() -> AsyncGenerator[AsyncSession, None]:
    """Standalone context manager for background tasks that aren't in a request."""
    async for s in get_db():
        yield s


async def init_db() -> None:
    """Create all tables. Called from app lifespan on startup.

    NOTE: For production, replace with Alembic migrations. For Phase 1 we use
    create_all() for simplicity.
    """
    # Import here so all model modules have a chance to register with Base.metadata.
    # As phases add models, import them here.
    engine = get_engine()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


async def close_db() -> None:
    global _engine, _sessionmaker
    if _engine is not None:
        await _engine.dispose()
        _engine = None
        _sessionmaker = None
