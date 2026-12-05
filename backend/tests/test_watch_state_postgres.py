"""Production-database checks. Use an isolated test database, never the application DB."""

import asyncio
import os
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI
from librarysync.api.deps import get_db
from librarysync.api.routes_addon_watch_state import router
from librarysync.connectors.metadata.base import MediaCandidate
from librarysync.core.metadata_enrichment import MetadataLookupThrottled
from librarysync.core.watch_pipeline import process_metadata_update_job
from librarysync.db.models import (
    Base,
    MediaItem,
    OutboxJob,
    RateLimitBucket,
    StremioAddonConfig,
    User,
    WatchedItem,
    WatchlistItem,
    WatchStateReceipt,
)
from librarysync.jobs import metadata_backfill
from librarysync.jobs.watch_state import drain_watch_state
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from test_addon_watch_state import AT, POSTER, movie_event, tmdb_provider

DATABASE = os.environ.get("WATCH_STATE_TEST_DATABASE_URL")
pytestmark = [pytest.mark.asyncio, pytest.mark.skipif(not DATABASE, reason="Isolated PostgreSQL test URL required")]


@pytest_asyncio.fixture
async def pg_context():
    schema = f"watch_state_test_{uuid.uuid4().hex}"
    admin = create_async_engine(DATABASE)
    async with admin.begin() as connection:
        await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_async_engine(DATABASE, connect_args={"options": f"-csearch_path={schema}"})
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        factory = async_sessionmaker(engine, expire_on_commit=False)
        async with factory() as db:
            db.add(User(id="u", username="u", password_hash="unused"))
            await db.flush()
            db.add(StremioAddonConfig(id="addon", user_id="u", watch_state_enabled=True))
            await db.commit()

        async def session():
            async with factory() as db:
                yield db

        app = FastAPI()
        app.include_router(router)
        app.dependency_overrides[get_db] = session
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            yield client, factory
    finally:
        await engine.dispose()
        async with admin.begin() as connection:
            await connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        await admin.dispose()


async def test_simultaneous_retry_creates_one_watch(pg_context):
    client, factory = pg_context
    url = "/stremio-addon/addon/watch_state/push/movie/tt0111161.json"
    results = await asyncio.gather(*(client.post(url, json=movie_event()) for _ in range(4)))
    assert [response.status_code for response in results] == [204] * 4
    async with factory() as db:
        assert await db.scalar(select(func.count()).select_from(WatchedItem)) == 1
        receipt = await db.scalar(select(WatchStateReceipt))
        assert receipt.duplicates == 3


async def test_simultaneous_initial_pulls_build_one_consistent_snapshot(pg_context):
    client, _ = pg_context
    results = await asyncio.gather(*(client.get("/stremio-addon/addon/watch_state/pull.json") for _ in range(4)))
    assert [response.status_code for response in results] == [200] * 4
    assert len({response.json()["version"] for response in results}) == 1


async def test_bulk_workers_claim_each_receipt_once(pg_context):
    client, factory = pg_context
    url = "/stremio-addon/addon/watch_state/push/series/tt0903747.json"
    for part in range(1, 3):
        body = {
            "id": f"bulk-{part}",
            "event": "played",
            "scope": "series",
            "at": AT,
            "metaId": "tt0903747",
            "part": part,
            "parts": 2,
            "videos": [{"videoId": f"tt0903747:1:{part}", "season": 1, "episode": part}],
        }
        assert (await client.post(url, json=body)).status_code == 204

    async def drain():
        async with factory() as db:
            return await drain_watch_state(db, limit=1)

    assert sum(await asyncio.gather(drain(), drain())) == 2
    async with factory() as db:
        assert await db.scalar(select(func.count()).select_from(WatchedItem)) == 2
        assert list((await db.scalars(select(WatchStateReceipt.status))).all()) == ["applied", "applied"]


async def test_metadata_lookup_waits_for_a_title_another_worker_holds(pg_context):
    _, factory = pg_context
    media = MediaItem(
        media_type="movie",
        title="tt0111161",
        imdb_id="tt0111161",
        raw={"source": "aiostreams_watch_state", "stremio_id": "tt0111161"},
    )
    async with factory() as holder, factory() as worker:
        holder.add(media)
        await holder.commit()
        await holder.get(MediaItem, media.id, with_for_update=True)
        job = OutboxJob(
            user_id="u", target_provider="internal", job_type="metadata_update", payload={"media_item_id": media.id}
        )
        with pytest.raises(MetadataLookupThrottled):
            await process_metadata_update_job(worker, job)
        await holder.rollback()


async def test_backfill_and_another_accounts_poster_job_do_not_duplicate_requests(pg_context, monkeypatch):
    _, factory = pg_context
    async with factory() as db:
        media = MediaItem(media_type="movie", title="Fictional Film", tmdb_id="11")
        db.add_all([media, User(id="owner", username="owner", password_hash="unused")])
        await db.flush()
        db.add(WatchlistItem(user_id="u", media_item_id=media.id, type="movie", source="simkl"))
        await db.commit()
        media_id = media.id

    requested, release_provider = asyncio.Event(), asyncio.Event()
    provider = tmdb_provider(owner="owner")

    async def details(*args):
        requested.set()
        await release_provider.wait()
        return MediaCandidate(
            provider="tmdb",
            provider_id="11",
            media_type="movie",
            title="Fictional Film",
            year=2026,
            imdb_id=None,
            poster_url=POSTER,
        )

    provider.get_details.side_effect = details
    monkeypatch.setattr(metadata_backfill, "extend_scheduled_job", AsyncMock())
    now = datetime.now(timezone.utc)
    async with factory() as backfill, factory() as outbox:
        job = OutboxJob(
            user_id="u",
            target_provider="internal",
            job_type="metadata_update",
            payload={"media_item_id": media_id, "poster_lookup": True},
        )
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(
                metadata_backfill._backfill_media_items(
                    backfill,
                    "u",
                    1,
                    None,
                    now=now,
                    tmdb_required=False,
                    episode_refresh_cutoff=now,
                    metadata_refresh_delta=timedelta(days=14),
                    force_metadata_refresh=True,
                    force_episode_refresh=False,
                    provider_overrides={"tmdb": provider},
                    use_overrides_only=True,
                )
            )
            try:
                await asyncio.wait_for(requested.wait(), timeout=5)
                with pytest.raises(MetadataLookupThrottled):
                    await asyncio.wait_for(process_metadata_update_job(outbox, job), timeout=5)
            finally:
                release_provider.set()
        # A retry must reread the committed poster and settle without a second request.
        await process_metadata_update_job(outbox, job)
        row = await outbox.get(MediaItem, media_id)
        assert row.poster_url == POSTER
        assert row.metadata_refreshed_at is not None
        buckets = await outbox.execute(select(RateLimitBucket.user_id, RateLimitBucket.provider))
        assert buckets.all() == [("owner", "tmdb")]
    provider.get_details.assert_awaited_once_with("11", "movie")
