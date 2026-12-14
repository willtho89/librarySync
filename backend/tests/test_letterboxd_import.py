from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from librarysync.connectors.services.letterboxd import LetterboxdError
from librarysync.db.models import Integration
from librarysync.jobs import letterboxd_import


def film_payload(production_id: str = "a1") -> dict:
    return {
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
            {"type": "imdb", "id": "tt7618604", "url": "https://www.imdb.com/title/tt7618604/"},
            {"type": "tmdb", "id": "553585", "url": "https://www.themoviedb.org/movie/553585"},
        ],
    }


def test_extract_ids_and_raw_read_list_form_links():
    payload = film_payload()
    assert letterboxd_import._extract_imdb_id(payload) == "tt7618604"
    assert letterboxd_import._extract_tmdb_id(payload) == "553585"
    sanitized = letterboxd_import._sanitize_film_payload(payload)
    assert [entry["type"] for entry in sanitized["links"]] == ["letterboxd", "imdb", "tmdb"]
    assert sanitized["links"][2]["id"] == "553585"


def _integration(config: dict) -> Integration:
    return Integration(user_id="user-1", provider="letterboxd", status="connected", config=config)


async def _build_context(config: dict, fetch_me):
    db = AsyncMock()
    db.add = MagicMock()
    db.commit = AsyncMock()
    row = _integration(config)
    client = MagicMock()
    client.fetch_me = fetch_me
    secret_data = {"client_id": "c", "client_secret": "s", "refresh_token": "r"}
    with (
        patch.object(letterboxd_import, "LetterboxdClient", return_value=client),
        patch.object(letterboxd_import, "_ensure_letterboxd_access_token", new=AsyncMock(return_value="token")),
    ):
        result = await letterboxd_import._build_letterboxd_context(db, row, secret_data)
    return result, client, row


@pytest.mark.asyncio
async def test_build_context_raises_when_me_fails():
    # A /me failure must abort the run (raise) so the watermark is not advanced.
    with pytest.raises(LetterboxdError):
        await _build_context({}, AsyncMock(side_effect=LetterboxdError("boom")))


@pytest.mark.asyncio
async def test_build_context_caches_member_id():
    # A successful /me resolves and caches the member id for future runs.
    (_, _, member_id), _, row = await _build_context({}, AsyncMock(return_value={"id": "member-456"}))
    assert member_id == "member-456"
    assert row.config["member_id"] == "member-456"


@pytest.mark.asyncio
async def test_build_context_uses_cached_member_id():
    # A cached member id is used without calling /me again.
    (_, _, member_id), client, _ = await _build_context({"member_id": "cached-id"}, AsyncMock())
    assert member_id == "cached-id"
    client.fetch_me.assert_not_awaited()
