"""Watermark lifecycle: which user operations must clear the catchup watermark.

The watermark means "history fully imported up to this point". Operations that
make local history incomplete (clear-all, per-provider import-history reset,
disconnect) must clear it so the next import re-covers; manual single/bulk
deletes must not (they are intentional, not a time gap).
"""

from dataclasses import replace
from datetime import UTC

import httpx
import pytest
import pytest_asyncio
from librarysync import config
from librarysync.api import deps
from librarysync.core.integrations import clear_history_watermark
from librarysync.db.models import Base, Integration, User
from librarysync.main import create_app
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

WATERMARK = "2026-12-01T00:00:00+00:00"


# ---------------------------------------------------------------------------
# Unit tests for clear_history_watermark
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def db():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as session:
        session.add(User(id="user-1", username="alice", password_hash="x"))
        session.add(
            Integration(
                id="lb",
                user_id="user-1",
                provider="letterboxd",
                status="connected",
                config={"history_watermark_at": WATERMARK},
            )
        )
        session.add(
            Integration(
                id="trakt",
                user_id="user-1",
                provider="trakt",
                status="connected",
                config={"history_watermark_at": WATERMARK},
            )
        )
        session.add(
            Integration(
                id="simkl",
                user_id="user-1",
                provider="simkl",
                status="connected",
                config={"member_name": "someone"},  # no watermark
            )
        )
        await session.commit()
        yield session
    await engine.dispose()


async def _config(db, integration_id):
    result = await db.execute(select(Integration).where(Integration.id == integration_id))
    return result.scalars().first().config or {}


@pytest.mark.asyncio
async def test_clear_specific_provider_leaves_others(db):
    cleared = await clear_history_watermark(db, "user-1", "letterboxd")
    await db.commit()
    assert cleared is True
    assert "history_watermark_at" not in await _config(db, "lb")
    # Other providers' watermarks are untouched
    assert (await _config(db, "trakt"))["history_watermark_at"] == WATERMARK


@pytest.mark.asyncio
async def test_clear_all_providers(db):
    cleared = await clear_history_watermark(db, "user-1")
    await db.commit()
    assert cleared is True
    assert "history_watermark_at" not in await _config(db, "lb")
    assert "history_watermark_at" not in await _config(db, "trakt")
    # Integration without a watermark is unchanged
    assert (await _config(db, "simkl")) == {"member_name": "someone"}


@pytest.mark.asyncio
async def test_clear_no_watermark_returns_false(db):
    cleared = await clear_history_watermark(db, "user-1", "simkl")
    assert cleared is False


@pytest.mark.asyncio
async def test_clear_unknown_provider_returns_false(db):
    cleared = await clear_history_watermark(db, "user-1", "stremio")
    assert cleared is False


@pytest.mark.asyncio
async def test_clear_is_staged_not_committed(db):
    await clear_history_watermark(db, "user-1", "letterboxd")
    # Before commit, a fresh session still sees the watermark (not persisted).
    engine = db.bind
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as fresh:
        result = await fresh.execute(select(Integration).where(Integration.id == "lb"))
        assert (result.scalars().first().config or {})["history_watermark_at"] == WATERMARK
    await db.commit()
    assert "history_watermark_at" not in await _config(db, "lb")


# ---------------------------------------------------------------------------
# Endpoint tests (app + client, get_current_user overridden)
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def app_settings(monkeypatch):
    updated = replace(config.settings, secret_key="k" * 48, allow_registration=True, max_users=-1)
    monkeypatch.setattr(config, "settings", updated)
    monkeypatch.setattr(deps, "settings", updated)


@pytest_asyncio.fixture
async def history_client():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)

    user = User(id="user-1", username="alice", password_hash="x")
    integration = Integration(
        id="lb",
        user_id="user-1",
        provider="letterboxd",
        status="connected",
        config={"history_watermark_at": WATERMARK},
    )
    async with factory() as session:
        session.add_all([user, integration])
        await session.commit()

    async def _db():
        async with factory() as session:
            yield session

    app = create_app()
    app.dependency_overrides[deps.get_db] = _db
    app.dependency_overrides[deps.get_current_user] = lambda: user
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        yield http, factory
    await engine.dispose()


async def _lb_config(factory):
    async with factory() as session:
        result = await session.execute(select(Integration).where(Integration.id == "lb"))
        return result.scalars().first().config or {}


@pytest.mark.asyncio
async def test_clear_all_history_clears_watermark(history_client):
    client, factory = history_client
    response = await client.delete("/api/history/items")
    assert response.status_code == 200
    assert "history_watermark_at" not in await _lb_config(factory)


@pytest.mark.asyncio
async def test_clear_import_history_clears_its_provider_watermark(history_client):
    client, factory = history_client
    response = await client.post("/api/history/import-history/clear", json={"provider": "letterboxd"})
    assert response.status_code == 200
    assert "history_watermark_at" not in await _lb_config(factory)


@pytest.mark.asyncio
async def test_clear_import_history_other_provider_keeps_letterboxd_watermark(history_client):
    client, factory = history_client
    response = await client.post("/api/history/import-history/clear", json={"provider": "trakt"})
    assert response.status_code == 200
    # letterboxd's watermark is untouched by a trakt reset
    assert (await _lb_config(factory))["history_watermark_at"] == WATERMARK


@pytest.mark.asyncio
async def test_letterboxd_disconnect_clears_watermark(history_client):
    from librarysync.api.routes_integrations import _clear_letterboxd_profile

    config_dict = {
        "member_id": "m",
        "member_name": "n",
        "history_watermark_at": WATERMARK,
    }
    _clear_letterboxd_profile(config_dict)
    assert "member_id" not in config_dict
    assert "history_watermark_at" not in config_dict


@pytest.mark.asyncio
async def test_single_delete_does_not_clear_watermark(history_client):
    from librarysync.db.models import MediaItem, WatchedItem

    client, factory = history_client
    # Add a watched item so the single-delete endpoint has something to remove.
    async with factory() as session:
        media = MediaItem(id="media-1", title="Film", media_type="movie")
        session.add(media)
        await session.flush()
        from datetime import datetime

        session.add(
            WatchedItem(
                id="watch-1",
                user_id="user-1",
                media_item_id=media.id,
                watched_at=datetime(2026, 12, 5, tzinfo=UTC),
                source="letterboxd",
            )
        )
        await session.commit()

    response = await client.delete("/api/history/items/watch-1")
    assert response.status_code == 200
    # A manual single delete does not clear the watermark (not a time gap).
    assert (await _lb_config(factory))["history_watermark_at"] == WATERMARK
