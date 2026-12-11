"""Candidate builders for the Letterboxd import (diary + non-diary).

The builder tests are pure unit tests (dict in -> ImportCandidate out). The
pipeline tests run the shared ``process_import_candidates`` sink against an
in-memory SQLite database, following the ``test_import_claims.py`` fixture
pattern — no Postgres required.
"""

from datetime import datetime, timezone

import pytest
import pytest_asyncio
from librarysync.db.models import Base, OutboxJob, User, WatchedItem, WatchEvent, WatchSync
from librarysync.jobs import letterboxd_import
from librarysync.jobs.import_pipeline import (
    ImportCandidate,
    ImportItems,
    process_import_candidates,
)
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

NOW = datetime(2026, 12, 6, tzinfo=timezone.utc)
MEMBER_ID = "d6uSR"


def links() -> list[dict]:
    return [
        {"type": "letterboxd", "id": "4DLW", "url": "https://letterboxd.com/film/the-double-2013/"},
        {"type": "imdb", "id": "tt1663939", "url": "https://www.imdb.com/title/tt1663939/"},
        {"type": "tmdb", "id": "166393", "url": "https://www.themoviedb.org/movie/166393"},
    ]


def non_diary_item(
    production_id: str = "4DLW",
    title: str = "The Double",
    when_watched: str | None = "2026-12-05T01:09:41Z",
    rel_rating: object = 3.5,
    rewatched: bool = False,
    diary_entries: list | None = None,
    community_rating: object | None = 3.5846,
    member_id: str = MEMBER_ID,
) -> dict:
    """A watched-list film item. ``diary_entries=[]`` => non-diary watch."""
    relationship: dict = {
        "watched": True,
        "whenWatched": when_watched,
        "rating": rel_rating,
        "type": "Film",
        "productionId": production_id,
        "memberId": member_id,
        "rewatched": rewatched,
    }
    if diary_entries is None:
        diary_entries = []
    relationship["diaryEntries"] = diary_entries
    item: dict = {
        "type": "FilmSummary",
        "id": production_id,
        "name": title,
        "releaseYear": 2013,
        "links": links(),
        "relationships": [
            {"member": {"id": member_id}, "relationship": relationship, "type": "MemberFilmRelationship"}
        ],
    }
    if community_rating is not None:
        item["rating"] = community_rating
    return item


def diary_entry(entry_id: str = "hDvhuL", diary_date: str = "2026-12-05T01:09:41Z", rating: object = 3.5) -> dict:
    return {
        "id": entry_id,
        "diaryDate": diary_date,
        "rating": rating,
        "rewatch": False,
        "film": {"id": "4DLW", "name": "The Double", "releaseYear": 2013, "links": links()},
    }


@pytest_asyncio.fixture
async def factory():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    yield async_sessionmaker(engine, autoflush=False, expire_on_commit=False)
    await engine.dispose()


# --- builder: non-diary ---


def test_non_diary_candidate_fields():
    candidate = letterboxd_import._build_non_diary_candidate(non_diary_item(), MEMBER_ID, NOW)
    assert candidate is not None
    assert candidate.entry_key == "non_diary:4DLW"
    assert candidate.watched_at == datetime(2026, 12, 5, 1, 9, 41, tzinfo=timezone.utc)
    assert candidate.rating == 3.5
    assert candidate.is_rewatch is False
    assert candidate.media_type == "movie"
    assert candidate.external_id == "4DLW"
    raw = candidate.raw
    assert raw["mark_type"] == "non_diary"
    assert raw["film_id"] == "4DLW"
    assert raw["imdb_id"] == "tt1663939"
    assert raw["tmdb_id"] == "166393"
    assert raw["rating"] == 3.5
    assert raw["whenWatched"] == "2026-12-05T01:09:41Z"
    assert raw["diaryEntries"] == []


def test_diary_candidate_unchanged():
    candidate = letterboxd_import._build_candidate(diary_entry(), NOW)
    assert candidate is not None
    assert candidate.entry_key == "entry:hDvhuL"
    assert candidate.watched_at == datetime(2026, 12, 5, 1, 9, 41, tzinfo=timezone.utc)
    assert candidate.raw["mark_type"] == "diary"


def test_non_diary_no_ids_returns_none():
    item = {
        "type": "FilmSummary",
        "name": "No Ids Film",
        "releaseYear": 2010,
        "relationships": [
            {
                "relationship": {
                    "watched": True,
                    "whenWatched": "2026-01-01T00:00:00Z",
                    "rating": 3.0,
                    "memberId": MEMBER_ID,
                    "diaryEntries": [],
                },
                "type": "MemberFilmRelationship",
            }
        ],
    }
    assert letterboxd_import._build_non_diary_candidate(item, MEMBER_ID, NOW) is None


def test_non_diary_when_watched_null_uses_now():
    candidate = letterboxd_import._build_non_diary_candidate(non_diary_item(when_watched=None), MEMBER_ID, NOW)
    assert candidate is not None
    assert candidate.watched_at == NOW


def test_non_diary_rating_coercion():
    assert letterboxd_import._build_non_diary_candidate(non_diary_item(rel_rating=6.0), MEMBER_ID, NOW).rating is None
    assert letterboxd_import._build_non_diary_candidate(non_diary_item(rel_rating=3.5), MEMBER_ID, NOW).rating == 3.5
    assert letterboxd_import._build_non_diary_candidate(non_diary_item(rel_rating="4"), MEMBER_ID, NOW).rating == 4.0


def test_non_diary_rewatched():
    candidate = letterboxd_import._build_non_diary_candidate(non_diary_item(rewatched=True), MEMBER_ID, NOW)
    assert candidate is not None
    assert candidate.is_rewatch is True


def test_non_diary_no_relationship_skipped_with_warning(caplog):
    item = {
        "type": "FilmSummary",
        "id": "abcd",
        "name": "No Rel Film",
        "releaseYear": 2010,
        "links": links(),
    }
    with caplog.at_level("WARNING"):
        candidate = letterboxd_import._build_non_diary_candidate(item, MEMBER_ID, NOW)
    assert candidate is None
    assert any("no watched relationship" in record.message for record in caplog.records)


def test_non_diary_diary_entry_is_not_non_diary():
    # A film with a diary entry is owned by the diary walk, never non-diary.
    assert (
        letterboxd_import._build_non_diary_candidate(non_diary_item(diary_entries=["hDvhuL"]), MEMBER_ID, NOW) is None
    )


def test_non_diary_uses_relationship_rating_not_community():
    # Community rating 3.5846 is off the 0.5 grid; the relationship's 3.5 wins.
    candidate = letterboxd_import._build_non_diary_candidate(
        non_diary_item(community_rating=3.5846, rel_rating=3.5), MEMBER_ID, NOW
    )
    assert candidate is not None
    assert candidate.rating == 3.5
    assert candidate.raw["rating"] == 3.5


# --- pipeline (SQLite) ---


@pytest.mark.asyncio
async def test_non_diary_pipeline_creates_rows_and_dedupes(factory):
    async with factory() as db:
        db.add(User(id="u1", username="u1", password_hash="x"))
        await db.commit()

    candidate = letterboxd_import._build_non_diary_candidate(non_diary_item(), MEMBER_ID, NOW)
    assert candidate is not None

    async with factory() as db:
        assert await process_import_candidates(db, "u1", "letterboxd", [candidate], now=NOW) == 1

    async with factory() as db:
        watched = await db.scalar(select(func.count()).select_from(WatchedItem))
        events = await db.scalar(
            select(func.count()).select_from(WatchEvent).where(WatchEvent.event_type == "letterboxd_imported")
        )
        syncs = await db.scalar(select(func.count()).select_from(WatchSync))
        new_item_jobs = await db.scalar(
            select(func.count()).select_from(OutboxJob).where(OutboxJob.job_type == "new_item_added")
        )
        assert watched == 1
        assert events == 1
        assert syncs == 1
        assert new_item_jobs == 1

    # Reprocessing the same candidate is deduped by entry_key.
    async with factory() as db:
        assert await process_import_candidates(db, "u1", "letterboxd", [candidate], now=NOW) == 0


@pytest.mark.asyncio
async def test_non_diary_imports_even_if_diary_entry_already_imported(factory):
    async with factory() as db:
        db.add(User(id="u1", username="u1", password_hash="x"))
        await db.commit()

    # The film's diary entry is imported first (entry:{id} event).
    diary = letterboxd_import._build_candidate(diary_entry(), NOW)
    async with factory() as db:
        assert await process_import_candidates(db, "u1", "letterboxd", [diary], now=NOW) == 1

    # The same film also arrives as a non-diary candidate. The entry_key
    # namespaces are independent (entry:{id} vs non_diary:{film_id}), so the
    # non-diary import still runs, creating a second watch for the film.
    non_diary = letterboxd_import._build_non_diary_candidate(non_diary_item(diary_entries=[]), MEMBER_ID, NOW)
    assert non_diary is not None
    async with factory() as db:
        assert await process_import_candidates(db, "u1", "letterboxd", [non_diary], now=NOW) == 1
        watched = await db.scalar(select(func.count()).select_from(WatchedItem))
        assert watched == 2


@pytest.mark.asyncio
async def test_unresolvable_media_item_imports_zero_no_crash(factory):
    async with factory() as db:
        db.add(User(id="u1", username="u1", password_hash="x"))
        await db.commit()

    async def _build_items_none(db) -> ImportItems:
        return ImportItems(media_item=None, episode_item=None, show_item=None)

    candidate = ImportCandidate(
        entry_key="non_diary:unresolvable",
        watched_at=NOW,
        media_type="movie",
        raw={"source": "letterboxd", "mark_type": "non_diary"},
        rating=None,
        external_id=None,
        blacklist_ids=None,
        blacklist_enabled=False,
        is_rewatch=False,
        build_items=_build_items_none,
    )
    async with factory() as db:
        assert await process_import_candidates(db, "u1", "letterboxd", [candidate], now=NOW) == 0
