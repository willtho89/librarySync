from datetime import datetime, timezone

import httpx
import pytest
from librarysync.connectors.services import letterboxd
from librarysync.connectors.services.letterboxd import (
    DEFAULT_LETTERBOXD_API_BASE_URL,
    LetterboxdClient,
    extract_diary_entry_ids,
    extract_rewatched,
    extract_watched_relationship,
    extract_when_watched,
)

MEMBER = "m1"


def make_client() -> LetterboxdClient:
    return LetterboxdClient(
        api_base_url=DEFAULT_LETTERBOXD_API_BASE_URL,
        client_id="id",
        client_secret="secret",
        refresh_token="token",
    )


def film_item(
    production_id: str,
    *,
    imdb_id: str = "tt7618604",
    tmdb_id: str = "553585",
    when_watched: str | None = "2026-11-20T12:00:00Z",
    diary_entries: list[str] | None = None,
    rating: float | None = None,
    rewatched: bool = False,
    member_id: str = MEMBER,
    with_relationship: bool = True,
) -> dict:
    item: dict = {
        "id": production_id,
        "name": f"Film {production_id}",
        "releaseYear": 2020,
        "rating": 3.85,
        "links": [
            {
                "type": "letterboxd",
                "id": production_id,
                "url": f"https://letterboxd.com/film/film-{production_id}/",
            },
            {"type": "imdb", "id": imdb_id, "url": f"https://www.imdb.com/title/{imdb_id}/"},
            {"type": "tmdb", "id": tmdb_id, "url": f"https://www.themoviedb.org/movie/{tmdb_id}"},
        ],
    }
    if not with_relationship:
        return item
    inner: dict = {
        "type": "Film",
        "productionId": production_id,
        "memberId": member_id,
        "watched": True,
        "inWatchlist": False,
        "liked": False,
        "diaryEntries": [] if diary_entries is None else diary_entries,
        "rewatched": rewatched,
    }
    if when_watched is not None:
        inner["whenWatched"] = when_watched
    if rating is not None:
        inner["rating"] = rating
    item["relationships"] = [
        {
            "type": "MemberFilmRelationship",
            "member": {"id": member_id, "username": member_id},
            "relationship": inner,
        }
    ]
    return item


def install_transport(monkeypatch: pytest.MonkeyPatch, handler) -> None:
    monkeypatch.setattr(
        letterboxd,
        "get_http_client",
        lambda **_kwargs: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )


def pages_handler(pages: list[list[dict]]):
    """Serve ``pages`` in order; the last page has no ``next``. Records requests."""
    state = {"index": 0, "requests": []}

    def handler(request: httpx.Request) -> httpx.Response:
        state["requests"].append(request)
        index = state["index"]
        items = pages[index] if index < len(pages) else []
        next_cursor = f"start={(index + 1) * 100}" if index + 1 < len(pages) else None
        state["index"] += 1
        return httpx.Response(200, json={"next": next_cursor, "items": items})

    return handler, state


@pytest.mark.asyncio
async def test_full_walk_returns_all_pages_in_order(monkeypatch: pytest.MonkeyPatch):
    pages = [
        [film_item(f"a{i}") for i in range(3)],
        [film_item(f"b{i}") for i in range(3)],
        [film_item(f"c{i}") for i in range(3)],
    ]
    handler, state = pages_handler(pages)
    install_transport(monkeypatch, handler)

    entries = await make_client().get_watched("token", MEMBER)

    assert [item["id"] for item in entries] == [f"a{i}" for i in range(3)] + [f"b{i}" for i in range(3)] + [
        f"c{i}" for i in range(3)
    ]
    assert entries.truncated is False
    assert len(state["requests"]) == 3


@pytest.mark.asyncio
async def test_walk_dedupes_cross_page_duplicates(monkeypatch: pytest.MonkeyPatch):
    # a2 repeats on page 2, as if a new watch landed mid-walk and shifted the list
    pages = [
        [film_item("a1"), film_item("a2")],
        [film_item("a2"), film_item("a3")],
    ]
    handler, _ = pages_handler(pages)
    install_transport(monkeypatch, handler)

    entries = await make_client().get_watched("token", MEMBER)

    assert [item["id"] for item in entries] == ["a1", "a2", "a3"]


@pytest.mark.asyncio
async def test_since_walk_stops_at_first_older_item(monkeypatch: pytest.MonkeyPatch):
    page = [
        film_item("new", when_watched="2026-11-20T12:00:00Z"),
        film_item("old", when_watched="2026-11-20T10:00:00Z"),
        film_item("older", when_watched="2026-11-19T10:00:00Z"),
    ]
    handler, state = pages_handler([page, [film_item("next-page")]])
    install_transport(monkeypatch, handler)
    since = datetime(2026, 11, 20, 10, 30, tzinfo=timezone.utc)

    entries = await make_client().get_watched("token", MEMBER, since=since)

    assert [item["id"] for item in entries] == ["new"]
    assert len(state["requests"]) == 1  # never fetched page 2


@pytest.mark.asyncio
async def test_since_boundary_item_is_included(monkeypatch: pytest.MonkeyPatch):
    page = [
        film_item("at", when_watched="2026-11-20T12:00:00Z"),
        film_item("before", when_watched="2026-11-20T11:59:59Z"),
    ]
    handler, state = pages_handler([page])
    install_transport(monkeypatch, handler)
    since = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)

    entries = await make_client().get_watched("token", MEMBER, since=since)

    assert [item["id"] for item in entries] == ["at"]


def test_extractors_non_diary_item():
    relationship = extract_watched_relationship(film_item("a1"), MEMBER)
    assert relationship is not None
    assert extract_when_watched(relationship) == datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)
    assert extract_diary_entry_ids(relationship) == []
    assert extract_rewatched(relationship) is False


def test_extractors_diary_item():
    relationship = extract_watched_relationship(film_item("a1", diary_entries=["e1", "e2"], rewatched=True), MEMBER)
    assert relationship is not None
    assert extract_diary_entry_ids(relationship) == ["e1", "e2"]
    assert extract_rewatched(relationship) is True


@pytest.mark.asyncio
async def test_pagination_uses_cursor_param_not_bare_start(monkeypatch: pytest.MonkeyPatch):
    handler, state = pages_handler([[film_item("a1")], [film_item("b1")]])
    install_transport(monkeypatch, handler)

    await make_client().get_watched("token", MEMBER)

    first, second = state["requests"]
    assert first.url.params["member"] == MEMBER
    assert first.url.params["sort"] == "DateLatestFirst"
    assert first.url.params["perPage"] == "100"
    assert first.url.params.get("cursor") is None
    assert second.url.params["cursor"] == "start=100"
    assert "start" not in second.url.params


@pytest.mark.asyncio
async def test_walk_survives_server_per_page_clamp(monkeypatch: pytest.MonkeyPatch):
    handler, state = pages_handler([[film_item("a1")], [film_item("b1")]])
    install_transport(monkeypatch, handler)

    entries = await make_client().get_watched("token", MEMBER, per_page=100)

    assert [item["id"] for item in entries] == ["a1", "b1"]
    assert entries.truncated is False


@pytest.mark.asyncio
async def test_empty_watched_list(monkeypatch: pytest.MonkeyPatch):
    handler, state = pages_handler([])
    install_transport(monkeypatch, handler)

    entries = await make_client().get_watched("token", MEMBER)

    assert entries == []
    assert entries.truncated is False
    assert len(state["requests"]) == 1


@pytest.mark.asyncio
async def test_walk_terminates_on_empty_page_with_next(monkeypatch: pytest.MonkeyPatch):
    calls = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["count"] += 1
        if calls["count"] == 1:
            return httpx.Response(200, json={"next": "start=100", "items": [film_item("a1")]})
        if calls["count"] == 2:
            # non-empty next but no items
            return httpx.Response(200, json={"next": "start=200", "items": []})
        return httpx.Response(200, json={"next": None, "items": []})

    install_transport(monkeypatch, handler)

    entries = await make_client().get_watched("token", MEMBER)

    assert [item["id"] for item in entries] == ["a1"]
    assert calls["count"] == 3


@pytest.mark.asyncio
async def test_404_raises_letterboxd_error(monkeypatch: pytest.MonkeyPatch):
    install_transport(
        monkeypatch,
        lambda _request: httpx.Response(404, json={"error": True, "message": "Object not found for ID: 11482650"}),
    )

    with pytest.raises(letterboxd.LetterboxdError) as excinfo:
        await make_client().get_watched("token", MEMBER)

    assert excinfo.value.status_code == 404


@pytest.mark.asyncio
async def test_page_cap_sets_truncated(monkeypatch: pytest.MonkeyPatch):
    handler, state = pages_handler([[film_item(f"p{i}") for i in range(3)] for _ in range(3)])
    install_transport(monkeypatch, handler)

    entries = await make_client().get_watched("token", MEMBER, max_pages=1)

    assert len(entries) == 3
    assert entries.truncated is True
    assert len(state["requests"]) == 1


def test_watched_item_without_relationships():
    item = film_item("a1", with_relationship=False)
    assert extract_watched_relationship(item, MEMBER) is None
    assert extract_when_watched(None) is None
    assert extract_diary_entry_ids(None) == []
    assert extract_rewatched(None) is False


@pytest.mark.asyncio
async def test_walk_includes_item_without_relationships(monkeypatch: pytest.MonkeyPatch):
    handler, _ = pages_handler([[film_item("a1", with_relationship=False), film_item("a2")]])
    install_transport(monkeypatch, handler)

    entries = await make_client().get_watched("token", MEMBER)

    assert [item["id"] for item in entries] == ["a1", "a2"]


def test_null_when_watched_extractor():
    relationship = extract_watched_relationship(film_item("a1", when_watched=None), MEMBER)
    assert relationship is not None
    assert extract_when_watched(relationship) is None


@pytest.mark.asyncio
async def test_since_walk_continues_past_null_when_watched(monkeypatch: pytest.MonkeyPatch):
    pages = [
        [
            film_item("no-date", when_watched=None),
            film_item("new", when_watched="2026-11-20T12:00:00Z"),
        ],
        [film_item("old", when_watched="2026-11-18T10:00:00Z")],
    ]
    handler, state = pages_handler(pages)
    install_transport(monkeypatch, handler)
    since = datetime(2026, 11, 19, 0, 0, tzinfo=timezone.utc)

    entries = await make_client().get_watched("token", MEMBER, since=since)

    assert [item["id"] for item in entries] == ["no-date", "new"]
    assert len(state["requests"]) == 2


def test_relationship_matching_member_id():
    other = film_item("a1", member_id="someone-else")["relationships"][0]
    mine = film_item("a1", member_id=MEMBER, diary_entries=["mine"])["relationships"][0]
    item = {
        "id": "a1",
        "name": "Film a1",
        "relationships": [other, mine],
    }
    relationship = extract_watched_relationship(item, MEMBER)
    assert relationship is not None
    assert relationship["memberId"] == MEMBER
    assert extract_diary_entry_ids(relationship) == ["mine"]
