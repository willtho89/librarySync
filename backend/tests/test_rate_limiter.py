import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.append(str(PROJECT_ROOT / "src"))

from librarysync.core import rate_limiter  # noqa: E402
from librarysync.core.rate_limiter import RateLimitConfig, RateLimiter  # noqa: E402
from librarysync.db.models import Base, RateLimitBucket  # noqa: E402


def _mock_settings(**overrides):
    base = {
        "tmdb_rate_limit_per_minute": 150,
        "tvdb_rate_limit_per_minute": 150,
        "trakt_rate_limit_per_minute": 60,
        "simkl_rate_limit_per_minute": 60,
        "letterboxd_rate_limit_per_minute": 30,
        "stremio_rate_limit_per_minute": 120,
        "anilist_rate_limit_per_minute": 90,
        "publicmetadb_rate_limit_per_minute": 120,
        "publicmetadb_rate_limit_max_requests": 300,
        "publicmetadb_rate_limit_interval_seconds": 10.0,
    }
    base.update(overrides)
    return SimpleNamespace(**base)


def test_publicmetadb_uses_window_limit() -> None:
    with patch.object(rate_limiter, "settings", _mock_settings()):
        configs = rate_limiter._build_rate_limit_configs()
    publicmetadb = configs["publicmetadb"]
    assert publicmetadb.capacity == 300.0
    assert publicmetadb.refill_per_second == 30.0


def test_publicmetadb_falls_back_to_per_minute_when_window_disabled() -> None:
    with patch.object(
        rate_limiter,
        "settings",
        _mock_settings(publicmetadb_rate_limit_max_requests=0),
    ):
        configs = rate_limiter._build_rate_limit_configs()
    publicmetadb = configs["publicmetadb"]
    assert publicmetadb.capacity == 120.0
    assert publicmetadb.refill_per_second == 2.0


@pytest_asyncio.fixture
async def db_session(tmp_path) -> AsyncSession:
    pytest.importorskip("aiosqlite")
    db_path = tmp_path / "rate-limit-acquire-test.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all, tables=[RateLimitBucket.__table__])
    session_factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with session_factory() as session:
        yield session
    await engine.dispose()


@pytest.mark.asyncio
async def test_acquire_blocks_until_token_reserved(db_session: AsyncSession):
    """A refused acquire must sleep for the refill and re-reserve a token."""
    limiter = RateLimiter({"letterboxd": RateLimitConfig(capacity=1.0, refill_per_second=1.0)})
    user = "user-1"

    # First acquire: the bucket is created with the single token reserved -> prompt.
    t0 = time.monotonic()
    await limiter.acquire(db_session, user, "letterboxd")
    assert time.monotonic() - t0 < 0.5

    # Second acquire: bucket is empty, so it must wait ~1s for the refill and then
    # reserve the token (not fall through unreserved).
    t1 = time.monotonic()
    await limiter.acquire(db_session, user, "letterboxd")
    assert time.monotonic() - t1 >= 0.5

    # The bucket is drained again: a token was actually reserved on the 2nd call.
    # Timing-dependent: this only holds while the bucket hasn't refilled a full
    # token (~1s at this rate), so it can flake on a stalled/slow CI.
    decision = await limiter.try_acquire(db_session, user, "letterboxd")
    assert decision is not None
    assert decision.allowed is False
