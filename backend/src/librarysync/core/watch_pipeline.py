from __future__ import annotations

import json
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, ClassVar

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from librarysync.config import settings
from librarysync.connectors.services.anilist import has_required_anilist_fields
from librarysync.connectors.services.letterboxd import has_required_letterboxd_fields
from librarysync.connectors.services.publicmetadb import has_required_publicmetadb_fields
from librarysync.connectors.services.simkl import has_required_simkl_fields
from librarysync.connectors.services.stremio import has_required_stremio_fields
from librarysync.connectors.services.trakt import has_required_trakt_fields
from librarysync.core.anime import is_anime
from librarysync.core.integrations import load_integration_with_secrets
from librarysync.core.metadata_enrichment import (
    LookupOutcome,
    MetadataLookupDenied,
    MetadataLookupFailed,
    MetadataLookupThrottled,
    enrich_watched_metadata,
    needs_metadata_lookup,
    needs_placeholder_lookup,
    refresh_episode_metadata,
    settle_metadata_lookup,
)
from librarysync.core.publicmetadb import is_publicmetadb_sync_enabled
from librarysync.core.watchlist import (
    backfill_show_episodes,
    check_and_update_watchlist,
    ensure_show_watchlist_item,
    refresh_watchlist_from_history,
)
from librarysync.db.models import (
    EpisodeItem,
    MediaItem,
    OutboxJob,
    WatchedItem,
    WatchSync,
)

SUCCESS_STATUSES = {
    "succeeded",
    "assumed_tracked",
    "synced_from_trakt",
    "synced_from_letterboxd",
    "synced_from_anilist",
    "synced_from_simkl",
    "synced_from_stremio",
    "synced_from_publicmetadb",
}
ACTIVE_OUTBOX_STATUSES = {"pending", "failed_retryable", "in_progress"}
LOCKED_TITLE_RETRY = timedelta(seconds=60)


def is_synced_status(status: str | None) -> bool:
    if not status:
        return False
    if status in SUCCESS_STATUSES:
        return True
    return status.startswith("synced_from_")


# Job types that set provider state from their payload; a newer payload queued while
# one is in flight must still be delivered. Other job types (plays, deletes, internal
# fan-out) would only duplicate the in-flight delivery.
SUCCESSOR_JOB_TYPES = {
    "push_rating",
    "remove_rating",
    "update_history",
    "update_log_entry",
    "push_watchlist",
    "remove_watchlist",
    "watchlist_update",
}


def _same_payload(left: object, right: object) -> bool:
    def _normalize(value: object) -> str:
        return json.dumps(value, sort_keys=True, default=str)

    return _normalize(left) == _normalize(right)


def _build_outbox_dedupe_key(
    user_id: str,
    provider: str,
    job_type: str,
    payload: dict[str, object],
) -> str | None:
    state_entry_id = payload.get("state_entry_id")
    if state_entry_id:
        return f"{user_id}:{provider}:rating:{state_entry_id}"
    watch_sync_id = payload.get("watch_sync_id")
    if watch_sync_id:
        return f"{user_id}:{provider}:{job_type}:{watch_sync_id}"
    watched_item_id = payload.get("watched_item_id")
    if watched_item_id:
        return f"{user_id}:{provider}:{job_type}:{watched_item_id}"
    watchlist_item_id = payload.get("watchlist_item_id")
    if watchlist_item_id:
        return f"{user_id}:{provider}:{job_type}:{watchlist_item_id}"
    if job_type == "watchlist_update":
        media_item_id = payload.get("media_item_id")
        if media_item_id:
            return f"{user_id}:{provider}:{job_type}:{media_item_id}"
    if job_type == "metadata_update":
        media_item_id = payload.get("media_item_id")
        if media_item_id:
            # A ready/running title lookup cannot stand in for a poster request.
            suffix = ":poster" if payload.get("poster_lookup") is True else ""
            return f"{user_id}:{provider}:{job_type}:{media_item_id}{suffix}"
    return None


async def enqueue_outbox_job(
    db: AsyncSession,
    *,
    user_id: str,
    target_provider: str,
    job_type: str,
    payload: dict[str, object],
    status: str = "pending",
) -> OutboxJob:
    dedupe_key = _build_outbox_dedupe_key(user_id, target_provider, job_type, payload)
    now = datetime.now(timezone.utc)
    if dedupe_key:
        result = await db.execute(
            select(OutboxJob).where(
                OutboxJob.dedupe_key == dedupe_key,
                OutboxJob.status.in_(ACTIVE_OUTBOX_STATUSES),
            )
        )
        matches = result.scalars().all()
        waiting = next((job for job in matches if job.status != "in_progress"), None)
        if waiting:
            waiting.payload = payload
            waiting.job_type = job_type
            waiting.status = status
            waiting.run_after = None
            waiting.last_error = None
            waiting.updated_at = now
            return waiting
        in_flight = next((job for job in matches if job.status == "in_progress"), None)
        if in_flight:
            if payload.get("state_entry_id"):
                # The in-flight operation owns its unique key until delivery finishes.
                # Its successor must remain durable without overwriting the payload being sent.
                dedupe_key = None
            elif job_type not in SUCCESSOR_JOB_TYPES or _same_payload(in_flight.payload, payload):
                return in_flight
            # Otherwise the in-flight job is delivering stale state: queue a successor that
            # keeps the key (only waiting jobs are unique) and runs once the current one ends.
    if status not in ACTIVE_OUTBOX_STATUSES:
        dedupe_key = None
    job = OutboxJob(
        user_id=user_id,
        target_provider=target_provider,
        job_type=job_type,
        payload=payload,
        status=status,
        dedupe_key=dedupe_key,
    )
    db.add(job)
    return job


class SyncStrategy(ABC):
    provider: ClassVar[str]

    @abstractmethod
    async def enqueue_new(
        self,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
        is_rewatch: bool,
        force: bool = False,
    ) -> None:
        raise NotImplementedError

    async def enqueue_update(
        self,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
        watched_at_updated: bool,
        rating_updated: bool,
        previous_watched_at: datetime | None = None,
    ) -> None:
        return None

    async def enqueue_delete(
        self,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
    ) -> None:
        return None


class SyncStrategyRegistry:
    def __init__(self, strategies: list[SyncStrategy]) -> None:
        self._strategies = {strategy.provider: strategy for strategy in strategies}

    def get(self, provider: str) -> SyncStrategy | None:
        return self._strategies.get(provider)

    def list(self) -> list[SyncStrategy]:
        return list(self._strategies.values())


class SyncCoordinator:
    def __init__(self, registry: SyncStrategyRegistry) -> None:
        self._registry = registry

    async def enqueue_new(
        self,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
        is_rewatch: bool,
        force: bool = False,
    ) -> None:
        for strategy in self._registry.list():
            await strategy.enqueue_new(db, watched, media_item, episode_item, is_rewatch, force=force)

    async def enqueue_update(
        self,
        provider: str,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
        watched_at_updated: bool,
        rating_updated: bool,
        previous_watched_at: datetime | None = None,
    ) -> None:
        strategy = self._registry.get(provider)
        if not strategy:
            return
        await strategy.enqueue_update(
            db,
            watched,
            media_item,
            episode_item,
            watched_at_updated,
            rating_updated,
            previous_watched_at,
        )

    async def enqueue_update_all(
        self,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
        watched_at_updated: bool,
        rating_updated: bool,
        previous_watched_at: datetime | None = None,
    ) -> None:
        for strategy in self._registry.list():
            await strategy.enqueue_update(
                db,
                watched,
                media_item,
                episode_item,
                watched_at_updated,
                rating_updated,
                previous_watched_at,
            )

    async def enqueue_delete(
        self,
        provider: str,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
    ) -> None:
        strategy = self._registry.get(provider)
        if not strategy:
            return
        await strategy.enqueue_delete(db, watched, media_item, episode_item)

    async def enqueue_delete_all(
        self,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
    ) -> None:
        await cancel_queued_pushes(db, watched.user_id, [watched.id])
        for strategy in self._registry.list():
            await strategy.enqueue_delete(db, watched, media_item, episode_item)


# Queued jobs that would (re)create a watch at a provider.
WATCH_PUSH_JOB_TYPES = ("new_item_added", "push_watched", "push_rating", "update_history", "update_log_entry")
WATCH_DELETED_ERROR = "Cancelled because the watch was deleted"


async def lock_watches_for_deletion(
    db: AsyncSession, user_id: str, watched_ids: Iterable[str] | None = None
) -> set[str]:
    """Exclusively lock watches about to be deleted and return the ids that still exist.

    Call this before reading delivery metadata or building provider removal jobs. An
    in-flight push holds a share lock on its watch until the provider write commits
    (process_outbox), so waiting here first means the WatchSync rows reloaded below
    carry the external ids that push stored, e.g. a new Letterboxd log entry.
    Passing no ids locks all of the user's watches.
    """
    query = select(WatchedItem.id).where(WatchedItem.user_id == user_id)
    if watched_ids is not None:
        ids = sorted({str(watched_id) for watched_id in watched_ids})
        if not ids:
            return set()
        query = query.where(WatchedItem.id.in_(ids))
    result = await db.execute(query.order_by(WatchedItem.id).with_for_update())
    locked = set(result.scalars().all())
    if locked:
        # Refresh delivery state read before the lock (identity map) with what is committed now.
        await db.execute(
            select(WatchSync)
            .where(WatchSync.watched_item_id.in_(sorted(locked)))
            .execution_options(populate_existing=True)
        )
    return locked


async def cancel_queued_pushes(db: AsyncSession, user_id: str, watched_item_ids: list[str] | None = None) -> int:
    """Cancel queued pushes for watches being deleted (all of the user's when ids is None).

    A push still waiting for a retry would otherwise recreate the deleted watch at the
    provider, possibly after the provider deletion already ran.
    """
    if watched_item_ids is not None and not watched_item_ids:
        return 0
    conditions = [
        OutboxJob.user_id == user_id,
        OutboxJob.status.in_(("pending", "failed_retryable")),
        OutboxJob.job_type.in_(WATCH_PUSH_JOB_TYPES),
    ]
    if watched_item_ids is not None:
        conditions.append(OutboxJob.payload["watched_item_id"].as_string().in_(watched_item_ids))
    result = await db.execute(select(OutboxJob).where(*conditions))
    jobs = result.scalars().all()
    now = datetime.now(timezone.utc)
    for job in jobs:
        job.status = "superseded"
        job.dedupe_key = None
        job.run_after = None
        job.last_error = WATCH_DELETED_ERROR
        job.updated_at = now
    return len(jobs)


async def enqueue_new_item_job(
    db: AsyncSession,
    user_id: str,
    watched_item_id: str,
    is_rewatch: bool | None = None,
    source: str | None = None,
) -> OutboxJob:
    payload: dict[str, object] = {"watched_item_id": watched_item_id}
    if is_rewatch is not None:
        payload["is_rewatch"] = bool(is_rewatch)
    if source:
        payload["source"] = source
    return await enqueue_outbox_job(
        db,
        user_id=user_id,
        target_provider="internal",
        job_type="new_item_added",
        payload=payload,
        status="pending",
    )


async def enqueue_watchlist_update_job(
    db: AsyncSession,
    user_id: str,
    media_item_id: str,
) -> OutboxJob:
    return await enqueue_outbox_job(
        db,
        user_id=user_id,
        target_provider="internal",
        job_type="watchlist_update",
        payload={"media_item_id": media_item_id},
        status="pending",
    )


async def enqueue_metadata_update_job(
    db: AsyncSession,
    user_id: str,
    media_item_id: str,
    *,
    poster_lookup: bool = False,
) -> OutboxJob:
    payload: dict[str, object] = {"media_item_id": media_item_id}
    if poster_lookup:
        payload["poster_lookup"] = True
    dedupe_key = _build_outbox_dedupe_key(user_id, "internal", "metadata_update", payload)
    # The session does not autoflush, so a job added earlier in this transaction is only in db.new.
    unflushed = next(
        (job for job in db.new if isinstance(job, OutboxJob) and job.dedupe_key == dedupe_key),
        None,
    )
    if unflushed:
        return unflushed
    existing = await db.scalar(
        select(OutboxJob).where(
            OutboxJob.dedupe_key == dedupe_key,
            OutboxJob.status.in_(ACTIVE_OUTBOX_STATUSES),
        )
    )
    if existing:
        # Requeueing would reset the backoff of a throttled or failing lookup.
        return existing
    return await enqueue_outbox_job(
        db,
        user_id=user_id,
        target_provider="internal",
        job_type="metadata_update",
        payload=payload,
        status="pending",
    )


async def process_new_item_job(db: AsyncSession, job: OutboxJob) -> None:
    payload = job.payload or {}
    watched_id = payload.get("watched_item_id")
    if not watched_id:
        raise ValueError("new_item_added requires watched_item_id")
    watched = await db.get(WatchedItem, str(watched_id))
    if not watched:
        raise ValueError("watched item not found")
    media_item = None
    episode_item = None
    if watched.media_item_id:
        media_item = await db.get(MediaItem, watched.media_item_id)
    if watched.episode_item_id:
        episode_item = await db.get(EpisodeItem, watched.episode_item_id)
        if episode_item and not media_item:
            media_item = await db.get(MediaItem, episode_item.show_media_item_id)
    if not media_item and not episode_item:
        raise ValueError("watched item missing media references")
    is_rewatch = bool(payload.get("is_rewatch"))

    await enrich_watched_metadata(db, watched.user_id, media_item, episode_item)
    if episode_item and media_item:
        await refresh_episode_metadata(db, watched.user_id, media_item, episode_item)
    show_status_evaluated = False
    if media_item and media_item.media_type in {"tv", "anime"}:
        await backfill_show_episodes(db, watched.user_id, media_item)
        _, show_status_evaluated = await ensure_show_watchlist_item(
            db,
            watched.user_id,
            media_item,
            watched_at=watched.watched_at,
        )
    # A newly created/restored show watchlist item was already evaluated by
    # ensure_show_watchlist_item; running check_and_update_watchlist on it
    # would evaluate the same status a second time.
    if media_item and not show_status_evaluated:
        await check_and_update_watchlist(
            db,
            watched.user_id,
            media_item.id,
            watched_at=watched.watched_at,
        )
    await _sync_to_integrations(db, watched, media_item, episode_item, is_rewatch)


async def process_watchlist_update_job(db: AsyncSession, job: OutboxJob) -> None:
    payload = job.payload or {}
    media_item_id = payload.get("media_item_id")
    if not media_item_id:
        raise ValueError("watchlist_update requires media_item_id")
    await refresh_watchlist_from_history(db, job.user_id, str(media_item_id))


async def process_metadata_update_job(db: AsyncSession, job: OutboxJob) -> None:
    payload = job.payload or {}
    media_item_id = payload.get("media_item_id")
    if not media_item_id:
        raise ValueError("metadata_update requires media_item_id")
    # The row lock keeps two lookups off one title, and populate_existing rereads a row the session already holds.
    media_item = await db.get(
        MediaItem,
        str(media_item_id),
        with_for_update={"skip_locked": True},
        populate_existing=True,
    )
    if media_item is None:
        if await db.scalar(select(MediaItem.id).where(MediaItem.id == str(media_item_id))):
            # Another worker holds the title. Try again once it is done.
            raise MetadataLookupThrottled(datetime.now(timezone.utc) + LOCKED_TITLE_RETRY)
        return
    require_poster = payload.get("poster_lookup") is True
    eligible = needs_metadata_lookup if require_poster else needs_placeholder_lookup
    if not eligible(media_item):
        return

    outcome = LookupOutcome(budgeted=True)
    await enrich_watched_metadata(db, job.user_id, media_item, None, outcome=outcome)
    result = settle_metadata_lookup(media_item, outcome, datetime.now(timezone.utc), require_poster=require_poster)
    if result == "throttled" and outcome.retry_at is not None:
        raise MetadataLookupThrottled(outcome.retry_at)
    if result == "failed":
        raise MetadataLookupFailed("; ".join(outcome.failed))
    if result == "denied":
        raise MetadataLookupDenied("; ".join(outcome.denied))


async def _sync_to_integrations(
    db: AsyncSession,
    watched: WatchedItem,
    media_item: MediaItem | None,
    episode_item: EpisodeItem | None,
    is_rewatch: bool,
) -> None:
    await SYNC_COORDINATOR.enqueue_new(db, watched, media_item, episode_item, is_rewatch)


class LetterboxdSyncStrategy(SyncStrategy):
    provider = "letterboxd"

    async def enqueue_new(
        self,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
        is_rewatch: bool,
        force: bool = False,
    ) -> None:
        if episode_item:
            return
        # Support movies and anime movies for Letterboxd
        if not media_item or media_item.media_type not in ("movie", "anime"):
            return
        if not media_item.imdb_id and not media_item.tmdb_id:
            return
        integration, secret_data = await load_integration_with_secrets(db, watched.user_id, "letterboxd")
        if not integration or not secret_data:
            return
        if not has_required_letterboxd_fields(secret_data):
            return
        watch_sync = await _get_watch_sync(db, watched.id, "letterboxd")
        if watch_sync and is_synced_status(watch_sync.status) and not force:
            return
        if watch_sync and watch_sync.status in {"pending", "in_progress"} and not force:
            return
        if not watch_sync:
            watch_sync = WatchSync(
                user_id=watched.user_id,
                watched_item_id=watched.id,
                provider="letterboxd",
                status="pending",
                is_rewatch=is_rewatch,
            )
            db.add(watch_sync)
            await db.flush()
        else:
            watch_sync.status = "pending"
            watch_sync.last_error = None

        imdb_id = media_item.imdb_id.lower() if media_item.imdb_id else None
        tmdb_id = media_item.tmdb_id if media_item.tmdb_id else None
        await enqueue_outbox_job(
            db,
            user_id=watched.user_id,
            target_provider="letterboxd",
            job_type="push_watched",
            payload={
                "watch_sync_id": watch_sync.id,
                "watched_item_id": watched.id,
                "media_item_id": media_item.id,
                "imdb_id": imdb_id,
                "tmdb_id": tmdb_id,
                "watched_at": watched.watched_at.isoformat(),
                "is_rewatch": is_rewatch,
                "rating": watched.rating,
            },
            status="pending",
        )

    async def enqueue_update(
        self,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
        watched_at_updated: bool,
        rating_updated: bool,
        previous_watched_at: datetime | None = None,
    ) -> None:
        if episode_item:
            return
        # Support movies and anime movies for Letterboxd
        if not media_item or media_item.media_type not in ("movie", "anime"):
            return
        integration, secret_data = await load_integration_with_secrets(db, watched.user_id, "letterboxd")
        if not integration or not secret_data:
            return
        if not has_required_letterboxd_fields(secret_data):
            return
        result = await db.execute(
            select(WatchSync).where(
                WatchSync.watched_item_id == watched.id,
                WatchSync.provider == "letterboxd",
            )
        )
        watch_sync = result.scalars().first()
        if not watch_sync or not watch_sync.external_id:
            return

        payload: dict[str, object] = {
            "entry_id": watch_sync.external_id,
            "watched_item_id": watched.id,
            "watch_sync_id": watch_sync.id,
        }
        if watched_at_updated:
            payload["watched_at"] = watched.watched_at.isoformat()
        if rating_updated and watched.rating is not None:
            payload["rating"] = watched.rating

        watch_sync.status = "pending"
        watch_sync.last_error = None

        await enqueue_outbox_job(
            db,
            user_id=watched.user_id,
            target_provider="letterboxd",
            job_type="update_log_entry",
            payload=payload,
            status="pending",
        )

    async def enqueue_delete(
        self,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
    ) -> None:
        if episode_item:
            return
        # Support movies and anime movies for Letterboxd
        if not media_item or media_item.media_type not in ("movie", "anime"):
            return
        integration, secret_data = await load_integration_with_secrets(db, watched.user_id, "letterboxd")
        if not integration or not secret_data:
            return
        if not has_required_letterboxd_fields(secret_data):
            return
        result = await db.execute(
            select(WatchSync).where(
                WatchSync.watched_item_id == watched.id,
                WatchSync.provider == "letterboxd",
            )
        )
        watch_sync = result.scalars().first()
        if not watch_sync or not watch_sync.external_id:
            return
        payload = {
            "entry_id": watch_sync.external_id,
            "watched_item_id": watched.id,
        }
        await enqueue_outbox_job(
            db,
            user_id=watched.user_id,
            target_provider="letterboxd",
            job_type="delete_log_entry",
            payload=payload,
            status="pending",
        )


@dataclass(frozen=True)
class HistorySyncConfig:
    provider: str
    has_required_fields: Callable[[dict[str, Any]], bool]
    build_payload: Callable[[MediaItem, EpisodeItem | None, datetime, float | None], dict[str, object] | None]
    client_id_attr: str | None = None
    client_secret_attr: str | None = None
    settings_required: bool = True
    include_history_id_on_delete: bool = False


class HistorySyncStrategy(SyncStrategy):
    def __init__(self, config: HistorySyncConfig) -> None:
        self._config = config
        self.provider = config.provider

    def _settings_ready(self) -> bool:
        if not self._config.settings_required:
            return True
        if not self._config.client_id_attr:
            return False
        if not getattr(settings, self._config.client_id_attr, None):
            return False
        # Providers without a client secret attribute (Trakt with PKCE) only need the client ID.
        if self._config.client_secret_attr is None:
            return True
        return bool(getattr(settings, self._config.client_secret_attr, None))

    async def _has_integration(self, db: AsyncSession, user_id: str) -> bool:
        integration, secret_data = await load_integration_with_secrets(db, user_id, self.provider)
        if not integration or not secret_data:
            return False
        if self.provider == "publicmetadb" and not is_publicmetadb_sync_enabled(dict(integration.config or {})):
            return False
        return self._config.has_required_fields(secret_data)

    async def enqueue_new(
        self,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
        is_rewatch: bool,
        force: bool = False,
    ) -> None:
        if not media_item:
            return
        if not self._settings_ready():
            return
        payload = self._config.build_payload(
            media_item,
            episode_item,
            watched.watched_at,
            watched.rating,
        )
        if not payload and force:
            await enrich_watched_metadata(db, watched.user_id, media_item, episode_item)
            payload = self._config.build_payload(
                media_item,
                episode_item,
                watched.watched_at,
                watched.rating,
            )
        if not payload:
            if force:
                await _mark_sync_failed(
                    db,
                    watched,
                    self.provider,
                    is_rewatch,
                    "Missing external IDs for sync",
                )
            return
        if not await self._has_integration(db, watched.user_id):
            return

        watch_sync = await _get_watch_sync(db, watched.id, self.provider)
        if watch_sync and is_synced_status(watch_sync.status) and not force:
            return
        if watch_sync and watch_sync.status in {"pending", "in_progress"} and not force:
            return

        has_same_day_synced_watch = await _has_same_day_synced_watch(
            db,
            watched.user_id,
            media_item.id if not episode_item else None,
            episode_item.id if episode_item else None,
            watched.watched_at,
            self.provider,
            watched.id,
        )
        now = datetime.now(timezone.utc)
        watch_status = "pending"
        if has_same_day_synced_watch and watched.rating is None:
            watch_status = "assumed_tracked"

        if not watch_sync:
            watch_sync = WatchSync(
                user_id=watched.user_id,
                watched_item_id=watched.id,
                provider=self.provider,
                status=watch_status,
                is_rewatch=is_rewatch,
            )
            if watch_status == "assumed_tracked":
                watch_sync.last_synced_at = now
            db.add(watch_sync)
            await db.flush()
        else:
            watch_sync.status = watch_status
            watch_sync.last_error = None
            if watch_status == "assumed_tracked":
                watch_sync.last_synced_at = now

        payload["watch_sync_id"] = watch_sync.id
        payload["watched_item_id"] = watched.id
        if watch_status != "assumed_tracked" and not has_same_day_synced_watch:
            await enqueue_outbox_job(
                db,
                user_id=watched.user_id,
                target_provider=self.provider,
                job_type="push_watched",
                payload=payload,
                status="pending",
            )
        if watched.rating is not None:
            rating_payload = dict(payload)
            rating_payload["rating"] = watched.rating
            await enqueue_outbox_job(
                db,
                user_id=watched.user_id,
                target_provider=self.provider,
                job_type="push_rating",
                payload=rating_payload,
                status="pending",
            )

    async def enqueue_update(
        self,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
        watched_at_updated: bool,
        rating_updated: bool,
        previous_watched_at: datetime | None = None,
    ) -> None:
        if not media_item:
            return
        if not self._settings_ready():
            return
        if not await self._has_integration(db, watched.user_id):
            return
        result = await db.execute(
            select(WatchSync).where(WatchSync.watched_item_id == watched.id, WatchSync.provider == self.provider)
        )
        watch_sync = result.scalars().first()
        if not watch_sync:
            return
        payload = self._config.build_payload(
            media_item,
            episode_item,
            watched.watched_at,
            watched.rating,
        )
        if not payload:
            return
        payload["watch_sync_id"] = watch_sync.id
        payload["watched_item_id"] = watched.id
        if watch_sync.external_id:
            payload["history_id"] = watch_sync.external_id
        if watched_at_updated:
            payload["watched_at"] = watched.watched_at.isoformat()
            if previous_watched_at:
                payload["previous_watched_at"] = previous_watched_at.isoformat()
        if rating_updated and watched.rating is not None:
            payload["rating"] = watched.rating

        watch_sync.status = "pending"
        watch_sync.last_error = None
        db.add(watch_sync)

        if watched_at_updated:
            await enqueue_outbox_job(
                db,
                user_id=watched.user_id,
                target_provider=self.provider,
                job_type="update_history",
                payload=payload,
                status="pending",
            )
        if rating_updated and watched.rating is not None:
            rating_payload = dict(payload)
            rating_payload["rating"] = watched.rating
            await enqueue_outbox_job(
                db,
                user_id=watched.user_id,
                target_provider=self.provider,
                job_type="push_rating",
                payload=rating_payload,
                status="pending",
            )

    async def enqueue_delete(
        self,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
    ) -> None:
        if not media_item:
            return
        if not self._settings_ready():
            return
        if not await self._has_integration(db, watched.user_id):
            return
        payload = self._config.build_payload(
            media_item,
            episode_item,
            watched.watched_at,
            watched.rating,
        )
        if not payload:
            return
        payload.pop("watched_at", None)
        payload.pop("rating", None)
        if self._config.include_history_id_on_delete:
            watch_sync = await _get_watch_sync(db, watched.id, self.provider)
            if watch_sync and watch_sync.external_id:
                payload["history_id"] = watch_sync.external_id
        payload["watched_item_id"] = watched.id
        await enqueue_outbox_job(
            db,
            user_id=watched.user_id,
            target_provider=self.provider,
            job_type="remove_history",
            payload=payload,
            status="pending",
        )


class TraktSyncStrategy(HistorySyncStrategy):
    def __init__(self) -> None:
        super().__init__(
            HistorySyncConfig(
                provider="trakt",
                has_required_fields=has_required_trakt_fields,
                build_payload=build_trakt_payload,
                client_id_attr="trakt_client_id",
                include_history_id_on_delete=True,
            )
        )


class SimklSyncStrategy(HistorySyncStrategy):
    def __init__(self) -> None:
        super().__init__(
            HistorySyncConfig(
                provider="simkl",
                has_required_fields=has_required_simkl_fields,
                build_payload=build_simkl_payload,
                client_id_attr="simkl_client_id",
                client_secret_attr="simkl_client_secret",  # noqa: S106 - settings attribute name
            )
        )


class PublicMetaDbSyncStrategy(HistorySyncStrategy):
    def __init__(self) -> None:
        super().__init__(
            HistorySyncConfig(
                provider="publicmetadb",
                has_required_fields=has_required_publicmetadb_fields,
                build_payload=build_publicmetadb_payload,
                settings_required=False,
                include_history_id_on_delete=True,
            )
        )


class StremioSyncStrategy(SyncStrategy):
    provider = "stremio"

    async def enqueue_new(
        self,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
        is_rewatch: bool,
        force: bool = False,
    ) -> None:
        if not media_item:
            return
        integration, secret_data = await load_integration_with_secrets(db, watched.user_id, "stremio")
        if not integration or not secret_data:
            return
        if not has_required_stremio_fields(secret_data):
            return
        payload = build_stremio_payload(media_item, episode_item, watched.watched_at)
        if not payload:
            return

        watch_sync = await _get_watch_sync(db, watched.id, "stremio")
        if watch_sync and is_synced_status(watch_sync.status) and not force:
            return
        if watch_sync and watch_sync.status in {"pending", "in_progress"} and not force:
            return

        if not watch_sync:
            watch_sync = WatchSync(
                user_id=watched.user_id,
                watched_item_id=watched.id,
                provider="stremio",
                status="pending",
                is_rewatch=is_rewatch,
            )
            db.add(watch_sync)
            await db.flush()
        else:
            watch_sync.status = "pending"
            watch_sync.last_error = None

        payload["watch_sync_id"] = watch_sync.id
        payload["watched_item_id"] = watched.id
        await enqueue_outbox_job(
            db,
            user_id=watched.user_id,
            target_provider="stremio",
            job_type="push_watched",
            payload=payload,
            status="pending",
        )

    async def enqueue_delete(
        self,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
    ) -> None:
        if not media_item:
            return
        integration, secret_data = await load_integration_with_secrets(db, watched.user_id, "stremio")
        if not integration or not secret_data:
            return
        if not has_required_stremio_fields(secret_data):
            return
        payload = build_stremio_payload(media_item, episode_item, watched.watched_at)
        if not payload:
            return
        payload.pop("watched_at", None)
        payload["watched_item_id"] = watched.id
        await enqueue_outbox_job(
            db,
            user_id=watched.user_id,
            target_provider="stremio",
            job_type="remove_watched",
            payload=payload,
            status="pending",
        )


async def _get_watch_sync(db: AsyncSession, watched_id: str, provider: str) -> WatchSync | None:
    result = await db.execute(
        select(WatchSync).where(
            WatchSync.watched_item_id == watched_id,
            WatchSync.provider == provider,
        )
    )
    return result.scalars().first()


async def _has_same_day_synced_watch(
    db: AsyncSession,
    user_id: str,
    media_item_id: str | None,
    episode_item_id: str | None,
    watched_at: datetime,
    provider: str,
    exclude_watched_id: str | None = None,
) -> bool:
    if not media_item_id and not episode_item_id:
        return False
    target_date = watched_at.date()
    confirmed_statuses = ("succeeded", f"synced_from_{provider}")
    query = (
        select(WatchedItem.id)
        .join(WatchSync, WatchSync.watched_item_id == WatchedItem.id)
        .where(
            WatchedItem.user_id == user_id,
            func.date(WatchedItem.watched_at) == target_date,
            WatchSync.provider == provider,
            WatchSync.status.in_(confirmed_statuses),
        )
    )
    if media_item_id:
        query = query.where(WatchedItem.media_item_id == media_item_id)
    if episode_item_id:
        query = query.where(WatchedItem.episode_item_id == episode_item_id)
    if exclude_watched_id:
        query = query.where(WatchedItem.id != exclude_watched_id)
    query = query.limit(1)
    result = await db.execute(query)
    return result.scalars().first() is not None


async def _mark_sync_failed(
    db: AsyncSession,
    watched: WatchedItem,
    provider: str,
    is_rewatch: bool,
    error_message: str,
) -> None:
    watch_sync = await _get_watch_sync(db, watched.id, provider)
    if not watch_sync:
        watch_sync = WatchSync(
            user_id=watched.user_id,
            watched_item_id=watched.id,
            provider=provider,
            status="failed_permanent",
            is_rewatch=is_rewatch,
            last_error=error_message,
        )
        db.add(watch_sync)
        return
    watch_sync.status = "failed_permanent"
    watch_sync.is_rewatch = is_rewatch
    watch_sync.last_error = error_message
    watch_sync.last_synced_at = None
    db.add(watch_sync)


def collect_external_ids(imdb_id: str | None, tmdb_id: str | None, tvdb_id: str | None) -> dict[str, object]:
    ids: dict[str, object] = {}
    if imdb_id:
        ids["imdb"] = imdb_id.lower()
    if tmdb_id:
        ids["tmdb"] = tmdb_id
    if tvdb_id:
        ids["tvdb"] = tvdb_id
    return ids


def build_history_payload(
    media_item: MediaItem,
    episode_item: EpisodeItem | None,
    watched_at: datetime,
    rating: float | None,
    id_builder: Callable[[str | None, str | None, str | None], dict[str, object]],
) -> dict[str, object] | None:
    if episode_item:
        show_ids = id_builder(media_item.imdb_id, media_item.tmdb_id, media_item.tvdb_id)
        episode_ids = id_builder(episode_item.imdb_id, episode_item.tmdb_id, episode_item.tvdb_id)
        if not show_ids and not episode_ids:
            return None
        payload: dict[str, object] = {
            "media_type": "tv",
            "season_number": episode_item.season_number,
            "episode_number": episode_item.episode_number,
            "watched_at": watched_at.isoformat(),
        }
        if show_ids:
            payload["show_ids"] = show_ids
        if episode_ids:
            payload["episode_ids"] = episode_ids
        if rating is not None:
            payload["rating"] = rating
        return payload

    # For movies or anime movies (treat anime as movie for non-anime providers)
    if media_item.media_type not in ("movie", "anime"):
        return None
    movie_ids = id_builder(media_item.imdb_id, media_item.tmdb_id, media_item.tvdb_id)
    if not movie_ids:
        return None
    payload: dict[str, object] = {
        "media_type": "movie",
        "movie_ids": movie_ids,
        "watched_at": watched_at.isoformat(),
    }
    if rating is not None:
        payload["rating"] = rating
    return payload


def build_trakt_payload(
    media_item: MediaItem,
    episode_item: EpisodeItem | None,
    watched_at: datetime,
    rating: float | None,
) -> dict[str, object] | None:
    return build_history_payload(
        media_item,
        episode_item,
        watched_at,
        rating,
        collect_external_ids,
    )


def build_simkl_payload(
    media_item: MediaItem,
    episode_item: EpisodeItem | None,
    watched_at: datetime,
    rating: float | None,
) -> dict[str, object] | None:
    return build_history_payload(
        media_item,
        episode_item,
        watched_at,
        rating,
        collect_external_ids,
    )


def build_publicmetadb_payload(
    media_item: MediaItem,
    episode_item: EpisodeItem | None,
    watched_at: datetime,
    rating: float | None,
) -> dict[str, object] | None:
    tmdb_id = media_item.tmdb_id
    if not tmdb_id:
        return None
    payload: dict[str, object] = {
        "tmdb_id": tmdb_id,
        "watched_at": watched_at.isoformat(),
    }
    if episode_item:
        if episode_item.season_number is None or episode_item.episode_number is None:
            return None
        payload["media_type"] = "tv"
        payload["season_number"] = episode_item.season_number
        payload["episode_number"] = episode_item.episode_number
    else:
        if media_item.media_type not in ("movie", "anime"):
            return None
        payload["media_type"] = "movie"
    if rating is not None:
        payload["rating"] = rating
    return payload


class AniListSyncStrategy(SyncStrategy):
    provider = "anilist"

    async def enqueue_new(
        self,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
        is_rewatch: bool,
        force: bool = False,
    ) -> None:
        # AniList only supports anime
        if not media_item or not is_anime(media_item):
            return

        # AniList requires anilist_id for syncing
        if not media_item.anilist_id:
            return

        integration, secret_data = await load_integration_with_secrets(db, watched.user_id, "anilist")
        if not integration or not secret_data:
            return
        if not has_required_anilist_fields(secret_data):
            return

        watch_sync = await _get_watch_sync(db, watched.id, "anilist")
        if watch_sync and is_synced_status(watch_sync.status) and not force:
            return
        if watch_sync and watch_sync.status in {"pending", "in_progress"} and not force:
            return

        if not watch_sync:
            watch_sync = WatchSync(
                user_id=watched.user_id,
                watched_item_id=watched.id,
                provider="anilist",
                status="pending",
                is_rewatch=is_rewatch,
            )
            db.add(watch_sync)
            await db.flush()
        else:
            watch_sync.status = "pending"
            watch_sync.last_error = None

        # Build payload for AniList
        payload: dict[str, object] = {
            "watch_sync_id": watch_sync.id,
            "watched_item_id": watched.id,
            "media_item_id": media_item.id,
            "anilist_id": media_item.anilist_id,
            "watched_at": watched.watched_at.isoformat(),
            "is_rewatch": is_rewatch,
        }

        if watched.rating is not None:
            payload["rating"] = watched.rating

        # For TV shows/episodes, include episode information for progress tracking
        if episode_item:
            payload["is_episode"] = True
            payload["episode_number"] = episode_item.episode_number

        await enqueue_outbox_job(
            db,
            user_id=watched.user_id,
            target_provider="anilist",
            job_type="push_watched",
            payload=payload,
            status="pending",
        )

    async def enqueue_update(
        self,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
        watched_at_updated: bool,
        rating_updated: bool,
        previous_watched_at: datetime | None = None,
    ) -> None:
        if not media_item or not is_anime(media_item):
            return
        if not media_item.anilist_id:
            return

        integration, secret_data = await load_integration_with_secrets(db, watched.user_id, "anilist")
        if not integration or not secret_data:
            return
        if not has_required_anilist_fields(secret_data):
            return

        result = await db.execute(
            select(WatchSync).where(
                WatchSync.watched_item_id == watched.id,
                WatchSync.provider == "anilist",
            )
        )
        watch_sync = result.scalars().first()
        if not watch_sync or not watch_sync.external_id:
            return

        # Only update if rating changed (AniList doesn't support updating watched date)
        if not rating_updated or watched.rating is None:
            return

        payload: dict[str, object] = {
            "entry_id": watch_sync.external_id,
            "watched_item_id": watched.id,
            "watch_sync_id": watch_sync.id,
            "anilist_id": media_item.anilist_id,
            "rating": watched.rating,
        }

        watch_sync.status = "pending"
        watch_sync.last_error = None

        await enqueue_outbox_job(
            db,
            user_id=watched.user_id,
            target_provider="anilist",
            job_type="push_rating",
            payload=payload,
            status="pending",
        )

    async def enqueue_delete(
        self,
        db: AsyncSession,
        watched: WatchedItem,
        media_item: MediaItem | None,
        episode_item: EpisodeItem | None,
    ) -> None:
        if not media_item or not is_anime(media_item):
            return

        integration, secret_data = await load_integration_with_secrets(db, watched.user_id, "anilist")
        if not integration or not secret_data:
            return
        if not has_required_anilist_fields(secret_data):
            return

        result = await db.execute(
            select(WatchSync).where(
                WatchSync.watched_item_id == watched.id,
                WatchSync.provider == "anilist",
            )
        )
        watch_sync = result.scalars().first()
        if not watch_sync:
            return
        anilist_id = media_item.anilist_id
        if not watch_sync.external_id and not anilist_id:
            return

        payload: dict[str, object] = {
            "watched_item_id": watched.id,
            "watch_sync_id": watch_sync.id,
        }
        if watch_sync.external_id:
            payload["entry_id"] = watch_sync.external_id
        if anilist_id:
            payload["anilist_id"] = anilist_id

        watch_sync.status = "pending"
        watch_sync.last_error = None

        await enqueue_outbox_job(
            db,
            user_id=watched.user_id,
            target_provider="anilist",
            job_type="remove_history",
            payload=payload,
            status="pending",
        )


SYNC_STRATEGY_REGISTRY = SyncStrategyRegistry(
    [
        LetterboxdSyncStrategy(),
        TraktSyncStrategy(),
        SimklSyncStrategy(),
        PublicMetaDbSyncStrategy(),
        StremioSyncStrategy(),
        AniListSyncStrategy(),
    ]
)
SYNC_COORDINATOR = SyncCoordinator(SYNC_STRATEGY_REGISTRY)


def build_stremio_payload(
    media_item: MediaItem,
    episode_item: EpisodeItem | None,
    watched_at: datetime,
) -> dict[str, object] | None:
    item_id = _extract_stremio_item_id(media_item)
    if not item_id:
        return None
    if episode_item:
        video_id = _extract_stremio_video_id(media_item, episode_item)
        if not video_id:
            return None

    media_type = "series" if episode_item or media_item.media_type == "tv" else "movie"
    payload: dict[str, object] = {
        "item_id": item_id,
        "media_type": media_type,
        "watched_at": watched_at.isoformat(),
    }
    if media_item.title:
        payload["title"] = media_item.title
    if media_item.year is not None:
        payload["year"] = media_item.year
    if media_item.poster_url:
        payload["poster"] = media_item.poster_url

    state = _extract_stremio_state(media_item, episode_item)
    times_watched = _coerce_int(state.get("timesWatched"))
    flagged_watched = _coerce_int(state.get("flaggedWatched"))
    payload["times_watched"] = max(times_watched or 0, 1)
    payload["flagged_watched"] = max(flagged_watched or 0, 1)

    if episode_item:
        payload["video_id"] = video_id
        payload["season_number"] = episode_item.season_number
        payload["episode_number"] = episode_item.episode_number

    return payload


def _extract_stremio_item_id(media_item: MediaItem) -> str | None:
    raw = media_item.raw if isinstance(media_item.raw, dict) else {}
    stremio_id = _coerce_str(raw.get("stremio_id"))
    if stremio_id:
        return stremio_id
    stremio_payload = raw.get("stremio")
    if isinstance(stremio_payload, dict):
        stremio_id = _coerce_str(stremio_payload.get("id") or stremio_payload.get("_id"))
        if stremio_id:
            return stremio_id
    if media_item.imdb_id:
        return media_item.imdb_id
    return None


def _extract_stremio_video_id(media_item: MediaItem, episode_item: EpisodeItem) -> str | None:
    raw = episode_item.raw if isinstance(episode_item.raw, dict) else {}
    stremio_video_id = _coerce_str(raw.get("stremio_video_id"))
    if not stremio_video_id:
        stremio_payload = raw.get("stremio")
        if isinstance(stremio_payload, dict):
            stremio_video_id = _coerce_str(stremio_payload.get("video_id") or stremio_payload.get("videoId"))
            if not stremio_video_id:
                state = stremio_payload.get("state")
                if isinstance(state, dict):
                    stremio_video_id = _coerce_str(state.get("video_id") or state.get("videoId"))
    if stremio_video_id:
        return stremio_video_id
    if episode_item.imdb_id:
        return episode_item.imdb_id
    if media_item.imdb_id:
        return f"{media_item.imdb_id}:{episode_item.season_number}:{episode_item.episode_number}"
    return None


def _extract_stremio_state(media_item: MediaItem, episode_item: EpisodeItem | None) -> dict[str, object]:
    raw = episode_item.raw if episode_item and isinstance(episode_item.raw, dict) else {}
    if not raw and isinstance(media_item.raw, dict):
        raw = media_item.raw
    stremio_payload = raw.get("stremio")
    if isinstance(stremio_payload, dict):
        state = stremio_payload.get("state")
        if isinstance(state, dict):
            return state
    state = raw.get("state")
    if isinstance(state, dict):
        return state
    return {}


def _coerce_str(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        cleaned = value.strip()
        return cleaned or None
    if isinstance(value, (int, float)):
        return str(value)
    return None


def _coerce_int(value: object) -> int | None:
    if value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if isinstance(value, str):
        cleaned = value.strip()
        if cleaned.isdigit():
            return int(cleaned)
    return None
