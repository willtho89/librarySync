"""Quick-import (watermark window) tests for the Letterboxd import strategy.

Covers window selection, the watermark advance, and fail-fast on fetch errors
or cursor loops (a limit-reached walk succeeds). Client fetches and the
candidate flush are mocked; the watermark logic under test is the real
``_import_for_integration``.
"""

import asyncio
import logging
import unittest
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch

from librarysync.connectors.services.letterboxd import LetterboxdError
from librarysync.connectors.services.pagination import PagedEntries
from librarysync.db.models import Integration
from librarysync.jobs.import_base import ImportContext
from librarysync.jobs.letterboxd_import import (
    LetterboxdImportStrategy,
    _read_watermark,
    _select_catchup_window_start,
)

MEMBER = "member-123"
NOW = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)


def film_item(
    production_id: str,
    *,
    when_watched: str | None = "2026-12-09T12:00:00Z",
    diary_entries: list[str] | None = None,
    rewatched: bool = False,
) -> dict:
    inner: dict = {
        "type": "Film",
        "productionId": production_id,
        "memberId": MEMBER,
        "watched": True,
        "inWatchlist": False,
        "liked": False,
        "diaryEntries": [] if diary_entries is None else diary_entries,
        "rewatched": rewatched,
    }
    if when_watched is not None:
        inner["whenWatched"] = when_watched
    return {
        "id": production_id,
        "name": f"Film {production_id}",
        "releaseYear": 2020,
        "links": [{"type": "letterboxd", "id": production_id, "url": f"https://letterboxd.com/film/{production_id}/"}],
        "relationships": [
            {
                "type": "MemberFilmRelationship",
                "member": {"id": MEMBER, "username": MEMBER},
                "relationship": inner,
            }
        ],
    }


def diary_entry(entry_id: str, diary_date: str) -> dict:
    return {
        "id": entry_id,
        "whenCreated": f"{diary_date}T10:00:00Z",
        "diaryDetails": {"diaryDate": diary_date},
        "film": {
            "id": f"p-{entry_id}",
            "name": f"Diary Film {entry_id}",
            "links": [{"type": "imdb", "id": "tt1234567"}],
        },
    }


def integration(config: dict | None) -> Integration:
    return Integration(user_id="user-1", provider="letterboxd", status="connected", config=config)


def run_strategy(
    cfg: dict | None,
    *,
    now: datetime = NOW,
    lookback_days: int = 7,
    films: PagedEntries | None = None,
    diary: list[dict] | None = None,
    films_exc: Exception | None = None,
    diary_exc: Exception | None = None,
    process_return: int = 0,
    watchlist_exc: Exception | None = None,
    watchlist_return: int = 0,
    token: str = "token",
    context_exc: Exception | None = None,
):
    """Run the strategy with mocked fetches/flush; return (result, client, db, process_mock)."""
    strategy = LetterboxdImportStrategy(lookback_days=lookback_days)
    client = MagicMock()
    if films_exc is not None:
        client.get_watched = AsyncMock(side_effect=films_exc)
    else:
        client.get_watched = AsyncMock(return_value=films if films is not None else PagedEntries())
    if diary_exc is not None:
        client.fetch_recent_log_entries = AsyncMock(side_effect=diary_exc)
    else:
        client.fetch_recent_log_entries = AsyncMock(return_value=diary if diary is not None else [])
    db = AsyncMock()
    db.add = MagicMock()  # SQLAlchemy add() is synchronous
    secret_data = {"client_id": "c", "client_secret": "s", "refresh_token": "r"}
    watchlist_mock = AsyncMock(side_effect=watchlist_exc) if watchlist_exc else AsyncMock(return_value=watchlist_return)
    row = integration(cfg)  # single instance: the strategy mutates this one
    with (
        patch(
            "librarysync.jobs.letterboxd_import.load_integration_with_secrets",
            new=AsyncMock(return_value=(row, secret_data)),
        ),
        patch(
            "librarysync.jobs.letterboxd_import._build_letterboxd_context",
            new=(
                AsyncMock(side_effect=context_exc)
                if context_exc is not None
                else AsyncMock(return_value=(client, token, MEMBER))
            ),
        ),
        patch(
            "librarysync.jobs.letterboxd_import.process_import_candidates",
            new=AsyncMock(return_value=process_return),
        ) as process_mock,
        patch("librarysync.jobs.letterboxd_import._import_watchlist_for_integration", new=watchlist_mock),
    ):
        try:
            result = asyncio.run(
                strategy.import_for_integration(
                    ImportContext(db=db, now=now),
                    row,
                    requested_at=None,
                )
            )
        except Exception as exc:  # noqa: BLE001 - asserted per-test
            result = exc
    return result, client, db, process_mock, row


class TestCatchupWindowSelection(unittest.TestCase):
    def test_watermark_present_uses_watermark_minus_24h(self) -> None:
        watermark = datetime(2026, 12, 9, 12, 0, 0, tzinfo=UTC)
        expected = watermark - timedelta(hours=24)
        self.assertEqual(_select_catchup_window_start(watermark, NOW, 7), expected)

    def test_no_watermark_uses_lookback_bootstrap(self) -> None:
        expected = NOW - timedelta(days=7)
        self.assertEqual(_select_catchup_window_start(None, NOW, 7), expected)

    def test_read_watermark_missing_config(self) -> None:
        self.assertIsNone(_read_watermark(integration(None)))

    def test_read_watermark_no_key(self) -> None:
        self.assertIsNone(_read_watermark(integration({"member_id": MEMBER})))

    def test_read_watermark_valid(self) -> None:
        cfg = {"history_watermark_at": "2026-12-09T12:00:00+00:00"}
        self.assertEqual(_read_watermark(integration(cfg)), datetime(2026, 12, 9, 12, 0, 0, tzinfo=UTC))

    def test_read_watermark_malformed_treated_as_missing(self) -> None:
        self.assertIsNone(_read_watermark(integration({"history_watermark_at": "not-a-date"})))


class TestCatchupRun(unittest.TestCase):
    def test_first_run_passes_lookback_since_and_sets_watermark(self) -> None:
        films = PagedEntries([film_item("p1")])
        result, client, db, process, row = run_strategy(None, films=films, process_return=1)
        self.assertEqual(result.imported, 1)
        since = client.get_watched.await_args.kwargs["since"]
        self.assertEqual(since, NOW - timedelta(days=7))
        # Watermark advanced to now
        self.assertEqual(row.config["history_watermark_at"], NOW.isoformat())
        db.commit.assert_awaited()

    def test_watermark_run_passes_watermark_minus_24h_since(self) -> None:
        watermark = datetime(2026, 12, 9, 12, 0, 0, tzinfo=UTC)
        cfg = {"history_watermark_at": watermark.isoformat()}
        films = PagedEntries([film_item("p1")])
        result, client, _, _, row = run_strategy(cfg, films=films, process_return=1)
        self.assertEqual(result.imported, 1)
        since = client.get_watched.await_args.kwargs["since"]
        self.assertEqual(since, watermark - timedelta(hours=24))
        # Watermark advanced to now, not the previous watermark
        self.assertEqual(row.config["history_watermark_at"], NOW.isoformat())

    def test_full_history_walk_uses_none_since_and_advances_watermark(self) -> None:
        # lookback_days < 0 is the codebase's full-history convention (import-all):
        # walk with since=None, and the watermark still advances to now.
        films = PagedEntries([film_item("p1")])
        result, client, _, _, row = run_strategy(None, films=films, lookback_days=-1, process_return=1)
        self.assertEqual(result.imported, 1)
        self.assertIsNone(client.get_watched.await_args.kwargs["since"])
        self.assertEqual(row.config["history_watermark_at"], NOW.isoformat())

    def test_empty_run_advances_watermark(self) -> None:
        result, _, db, process, row = run_strategy({"history_watermark_at": NOW.isoformat()})
        self.assertEqual(result.imported, 0)
        process.assert_not_awaited()
        self.assertEqual(row.config["history_watermark_at"], NOW.isoformat())
        db.commit.assert_awaited()

    def test_imports_diary_and_non_diary_candidates(self) -> None:
        films = PagedEntries([film_item("p1", diary_entries=[])])
        diary = [diary_entry("d1", "2026-12-09")]
        result, _, _, process, _ = run_strategy(None, films=films, diary=diary, process_return=2)
        self.assertEqual(result.imported, 2)
        # One flush call carrying both a diary and a non-diary candidate
        candidates = process.await_args.args[3]
        self.assertEqual(len(candidates), 2)

    def test_imports_non_diary_watch(self) -> None:
        films = PagedEntries([film_item("p1")])
        result, _, _, process, _ = run_strategy(None, films=films, process_return=1)
        self.assertEqual(result.imported, 1)
        candidates = process.await_args.args[3]
        self.assertEqual(len(candidates), 1)
        self.assertEqual(candidates[0].external_id, "p1")

    def test_rewatched_watch_is_imported(self) -> None:
        films = PagedEntries([film_item("p1", rewatched=True)])
        result, _, _, process, _ = run_strategy(None, films=films, process_return=1)
        self.assertEqual(result.imported, 1)
        self.assertEqual(len(process.await_args.args[3]), 1)

    def test_list_fetch_error_fails_and_keeps_watermark(self) -> None:
        cfg = {"history_watermark_at": NOW.isoformat()}
        result, _, db, _, row = run_strategy(cfg, films_exc=LetterboxdError("boom"))
        self.assertIsInstance(result, LetterboxdError)
        # Watermark unchanged, no commit of a new watermark
        self.assertEqual(row.config["history_watermark_at"], NOW.isoformat())

    def test_diary_fetch_error_fails_and_keeps_watermark(self) -> None:
        cfg = {"history_watermark_at": NOW.isoformat()}
        result, _, _, _, row = run_strategy(cfg, diary_exc=LetterboxdError("boom"))
        self.assertIsInstance(result, LetterboxdError)
        self.assertEqual(row.config["history_watermark_at"], NOW.isoformat())

    def test_context_failure_aborts_and_keeps_watermark(self) -> None:
        # A /me failure (member id unresolvable) aborts the whole run before any
        # fetch, so nothing is imported and the watermark is not advanced.
        cfg = {"history_watermark_at": NOW.isoformat()}
        result, _, _, _, row = run_strategy(cfg, context_exc=LetterboxdError("/me failed"))
        self.assertIsInstance(result, LetterboxdError)
        self.assertEqual(row.config["history_watermark_at"], NOW.isoformat())

    def test_limit_reached_walk_succeeds_and_advances_watermark(self) -> None:
        # A limit-reached (page-capped) walk succeeds: the newest entries are
        # saved and the watermark advances (older entries beyond the cap are
        # dropped). This is a known limit we own, not a failure.
        films = PagedEntries([film_item("p1")])
        films.truncated = True
        cfg = {"history_watermark_at": "2026-12-09T00:00:00+00:00"}
        result, _, _, _, row = run_strategy(cfg, films=films, process_return=1)
        self.assertEqual(result.imported, 1)
        self.assertEqual(row.config["history_watermark_at"], NOW.isoformat())

    def test_watermark_advances_to_now_not_max_seen(self) -> None:
        # An item watched long ago must not push the watermark back to its date.
        films = PagedEntries([film_item("p1", when_watched="2026-12-01T00:00:00Z")])
        cfg = {"history_watermark_at": "2026-12-09T00:00:00+00:00"}
        result, _, _, _, row = run_strategy(cfg, films=films, process_return=1)
        self.assertEqual(result.imported, 1)
        self.assertEqual(row.config["history_watermark_at"], NOW.isoformat())

    def test_unresolvable_item_skipped_run_continues(self) -> None:
        # One valid item + one with no watched relationship (unresolvable) →
        # the bad one is skipped, the run continues, watermark advances.
        valid = film_item("p1")
        no_rel = {"id": "p2", "name": "No Rel", "links": []}  # no relationships
        films = PagedEntries([valid, no_rel])
        result, _, _, process, row = run_strategy(None, films=films, process_return=1)
        self.assertEqual(result.imported, 1)
        self.assertEqual(len(process.await_args.args[3]), 1)
        self.assertEqual(row.config["history_watermark_at"], NOW.isoformat())

    def test_watchlist_failure_does_not_rollback_watermark(self) -> None:
        # The watermark is saved before the watchlist import, so a watchlist
        # failure leaves the history watermark in place.
        cfg = {"history_watermark_at": NOW.isoformat()}
        result, _, db, _, row = run_strategy(cfg, process_return=1, watchlist_exc=LetterboxdError("wl"))
        # The watchlist exception propagates out of the run...
        self.assertIsInstance(result, LetterboxdError)
        # ...but the history watermark was already committed to now.
        self.assertEqual(row.config["history_watermark_at"], NOW.isoformat())
        db.commit.assert_awaited()

    def test_run_summary_log_present(self) -> None:
        # A per-run summary is logged on success with the counts and the
        # watermark transition.
        films = PagedEntries([film_item("p1")])
        diary = [diary_entry("d1", "2026-12-09")]
        with self.assertLogs("librarysync.jobs.letterboxd_import", level=logging.INFO) as logs:
            result, _, _, _, _ = run_strategy(None, films=films, diary=diary, process_return=2)
        self.assertEqual(result.imported, 2)
        summaries = [line for line in logs.output if "Letterboxd import:" in line]
        self.assertTrue(summaries, "no summary log line")
        msg = summaries[-1]
        self.assertIn("mode=catchup", msg)
        self.assertIn("diary=1", msg)
        self.assertIn("non_diary=1", msg)
        self.assertIn("imported=2", msg)
        self.assertIn(f"watermark=none->{NOW.isoformat()}", msg)

    def test_garbage_watermark_uses_lookback_and_warns(self) -> None:
        # A malformed watermark falls back to the lookback bootstrap window and
        # logs a warning.
        cfg = {"history_watermark_at": "not-a-date"}
        films = PagedEntries([film_item("p1")])
        with self.assertLogs("librarysync.jobs.letterboxd_import", level=logging.WARNING) as logs:
            result, client, _, _, _ = run_strategy(cfg, films=films, process_return=1)
        self.assertEqual(result.imported, 1)
        since = client.get_watched.await_args.kwargs["since"]
        self.assertEqual(since, NOW - timedelta(days=7))
        self.assertTrue(any("malformed" in line for line in logs.output), "no malformed-watermark warning")

    def test_no_token_in_logs(self) -> None:
        # The access token must not leak into any log line.
        token = "SECRET-ACCESS-TOKEN-XYZ"
        films = PagedEntries([film_item("p1")])
        with self.assertLogs("librarysync.jobs.letterboxd_import", level=logging.DEBUG) as logs:
            run_strategy(None, films=films, process_return=1, token=token)
        for line in logs.output:
            self.assertNotIn(token, line, f"token leaked into log: {line}")
