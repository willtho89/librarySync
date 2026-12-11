"""Seed (import-all, full history) tests for the letterboxd import.

"Import All" walks the entire watched list and diary (since=None) and imports
everything, then sets the watermark to now. The seed path shares code with
catchup (only the window differs: since=None), so the watermark advance, the
fail-fast on fetch errors / truncated walks, and the empty library are already
covered by test_letterboxd_catchup.py with lookback_days=-1, and idempotency /
dedupe by test_letterboxd_candidates.py. Here we cover what is seed-specific:
a large full sweep yields every candidate (not a window's worth), and the diary
walker honours since=None (a full walk, not a cutoff).
"""

from unittest.mock import AsyncMock

import pytest
from librarysync.connectors.services.letterboxd import LetterboxdClient
from librarysync.connectors.services.pagination import PagedEntries
from test_letterboxd_catchup import NOW, diary_entry, film_item, run_strategy


def test_full_sweep_produces_every_candidate() -> None:
    # 100 non-diary + 50 diary. A full sweep must yield every candidate and
    # set the watermark to now. (Synchronous: run_strategy drives the async
    # strategy via asyncio.run, which can't run inside a pytest event loop.)
    films = PagedEntries([film_item(f"nd-{i}") for i in range(100)])
    diary = [diary_entry(f"d-{i}", "2026-12-09") for i in range(50)]
    result, client, _, process, row = run_strategy(None, films=films, diary=diary, lookback_days=-1, process_return=150)

    assert result.imported == 150
    assert client.get_watched.await_args.kwargs["since"] is None
    assert client.fetch_recent_log_entries.await_args.kwargs["since"] is None
    assert len(process.await_args.args[3]) == 150  # 100 non-diary + 50 diary
    assert row.config["history_watermark_at"] == NOW.isoformat()


@pytest.mark.asyncio
async def test_diary_walk_since_none_is_a_full_walk() -> None:
    # since=None must walk the whole diary with no cutoff. Before the fix this
    # raised AttributeError on since.tzinfo.
    client = LetterboxdClient(
        api_base_url="https://api.letterboxd.com",
        client_id="id",
        client_secret="secret",
        refresh_token="rt",
    )

    def entry(eid: str, date: str) -> dict:
        return {"id": eid, "diaryDetails": {"diaryDate": date}}

    pages = [
        {
            "items": [entry("e0", "2026-01-01"), entry("e1", "2026-01-02"), entry("e2", "2026-01-03")],
            "nextCursor": "c1",
        },
        {"items": [entry("e3", "2025-12-30"), entry("e4", "2025-12-29")], "nextCursor": "c2"},
        {"items": []},
    ]
    client._get_json = AsyncMock(side_effect=pages)

    entries = await client.fetch_recent_log_entries("token", since=None, member_id="member-123")

    assert [e["id"] for e in entries] == ["e0", "e1", "e2", "e3", "e4"]
