import logging
import random
from datetime import datetime, timedelta, timezone

from sqlalchemy import and_, exists, or_, select, union_all
from sqlalchemy.ext.asyncio import AsyncSession

from librarysync.connectors.metadata.base import EpisodeMetadataProvider, MetadataProvider
from librarysync.core.metadata_enrichment import (
    LookupOutcome,
    enrich_watched_metadata,
    is_watch_state_placeholder,
    missed_recently,
    no_recent_lookup_miss_clause,
    settle_metadata_lookup,
    watch_state_placeholder_clause,
)
from librarysync.core.metadata_providers import load_random_provider
from librarysync.core.scheduler import (
    claim_scheduled_job,
    complete_scheduled_job,
    extend_scheduled_job,
    fail_scheduled_job,
)
from librarysync.core.watch_pipeline import ACTIVE_OUTBOX_STATUSES
from librarysync.core.watchlist import (
    WATCHLIST_TERMINAL_STATUSES,
    backfill_show_episodes,
    episode_backfill_due_clause,
    episode_backfill_pending,
)
from librarysync.db.models import (
    EpisodeItem,
    Integration,
    IntegrationSecret,
    MediaItem,
    OutboxJob,
    ScheduledJob,
    WatchedItem,
    WatchlistItem,
)
from librarysync.db.session import SessionLocal, init_session_factory
from librarysync.jobs.simkl_calendar import process_simkl_calendar_once

logger = logging.getLogger(__name__)

METADATA_BACKFILL_JOB = "metadata_backfill"
METADATA_BACKFILL_FORCE_JOB = "metadata_backfill_force"
METADATA_BACKFILL_INTERVAL = timedelta(hours=9)
METADATA_BACKFILL_FORCE_INTERVAL = timedelta(days=3650)
METADATA_BACKFILL_LEASE = timedelta(hours=2)
METADATA_BACKFILL_RETRY_DELAY = timedelta(minutes=10)
METADATA_BACKFILL_BATCH_SIZE = 200
METADATA_BACKFILL_EPISODE_REFRESH_DELTA = timedelta(days=3)
METADATA_BACKFILL_METADATA_REFRESH_DELTA = timedelta(days=3)
METADATA_BACKFILL_SAMPLE_RATE = 0.10


async def process_metadata_backfill_once() -> int:
    calendar_processed = await process_simkl_calendar_once()
    init_session_factory()
    async with SessionLocal() as db:
        job = await claim_scheduled_job(
            db,
            METADATA_BACKFILL_FORCE_JOB,
            METADATA_BACKFILL_FORCE_INTERVAL,
            METADATA_BACKFILL_LEASE,
        )
        force_refresh = bool(job)
        if not job:
            job = await claim_scheduled_job(
                db,
                METADATA_BACKFILL_JOB,
                METADATA_BACKFILL_INTERVAL,
                METADATA_BACKFILL_LEASE,
            )
        if not job:
            return calendar_processed
        job_name = job.name
        try:
            await run_metadata_backfill(
                db,
                job,
                force_metadata_refresh=force_refresh,
                force_episode_refresh=force_refresh,
            )
        except Exception:
            logger.exception("Metadata backfill failed")
            await fail_scheduled_job(db, job_name, METADATA_BACKFILL_RETRY_DELAY)
            return calendar_processed
        interval = METADATA_BACKFILL_FORCE_INTERVAL if force_refresh else METADATA_BACKFILL_INTERVAL
        await complete_scheduled_job(db, job, interval)
    return 1 + calendar_processed


async def run_metadata_backfill(
    db: AsyncSession,
    job: ScheduledJob,
    batch_size: int = METADATA_BACKFILL_BATCH_SIZE,
    *,
    force_metadata_refresh: bool = False,
    force_episode_refresh: bool = False,
) -> None:
    logger.info("Starting metadata backfill")
    now = datetime.now(timezone.utc)
    tmdb_required = await _is_tmdb_required(db)
    provider_overrides = await _load_background_provider_overrides(db)
    use_overrides_only = True
    episode_refresh_cutoff = now - METADATA_BACKFILL_EPISODE_REFRESH_DELTA
    metadata_refresh_delta = METADATA_BACKFILL_METADATA_REFRESH_DELTA
    background_user_id = _select_background_user_id(provider_overrides)

    await _backfill_media_items(
        db,
        background_user_id,
        batch_size,
        job,
        now=now,
        tmdb_required=tmdb_required,
        episode_refresh_cutoff=episode_refresh_cutoff,
        metadata_refresh_delta=metadata_refresh_delta,
        force_metadata_refresh=force_metadata_refresh,
        force_episode_refresh=force_episode_refresh,
        provider_overrides=provider_overrides,
        use_overrides_only=use_overrides_only,
    )

    logger.info("Finished metadata backfill")


async def _backfill_media_items(
    db: AsyncSession,
    user_id: str,
    batch_size: int,
    job: ScheduledJob,
    *,
    now: datetime,
    tmdb_required: bool,
    episode_refresh_cutoff: datetime,
    metadata_refresh_delta: timedelta,
    force_metadata_refresh: bool,
    force_episode_refresh: bool,
    provider_overrides: dict[str, MetadataProvider],
    use_overrides_only: bool,
) -> None:
    tmdb_provider = provider_overrides.get("tmdb")
    tmdb_override = tmdb_provider if isinstance(tmdb_provider, EpisodeMetadataProvider) else None
    retries_first = False
    if tmdb_required and tmdb_override is not None:
        if job is not None:
            retries_first = await _take_episode_retry_turn(db, job, now)
        await _resume_episode_backfills(
            db, user_id, batch_size, job, now, tmdb_override, allow_failed_seasons=retries_first
        )

    direct_ids = select(WatchedItem.media_item_id.label("media_item_id")).where(
        WatchedItem.media_item_id.is_not(None),
    )
    episode_ids = select(EpisodeItem.show_media_item_id.label("media_item_id")).join(
        WatchedItem, WatchedItem.episode_item_id == EpisodeItem.id
    )
    # Placeholders that are only watchlisted, dropped, rated or in playback have no watch to find them by.
    placeholder_ids = select(MediaItem.id.label("media_item_id")).where(
        watch_state_placeholder_clause(),
        no_recent_lookup_miss_clause(now),
    )
    watchlist_ids = (
        select(WatchlistItem.media_item_id.label("media_item_id"))
        .join(MediaItem, MediaItem.id == WatchlistItem.media_item_id)
        .where(
            MediaItem.poster_url.is_(None),
            no_recent_lookup_miss_clause(now),
            WatchlistItem.status.not_in(WATCHLIST_TERMINAL_STATUSES),
        )
    )
    union_ids = union_all(direct_ids, episode_ids, placeholder_ids, watchlist_ids).subquery()

    missing_predicate = _missing_metadata_predicate(tmdb_required)
    episode_predicate = _episode_refresh_predicate(tmdb_required, episode_refresh_cutoff)
    candidate_predicate = (
        or_(missing_predicate, episode_predicate) if episode_predicate is not None else missing_predicate
    )

    # Keyset pagination: rows fixed in one batch leave the candidate set, which would shift an OFFSET.
    last_id = ""
    while True:
        result = await db.execute(
            select(MediaItem.id)
            .join(union_ids, union_ids.c.media_item_id == MediaItem.id)
            .where(
                MediaItem.id > last_id,
                MediaItem.media_type.in_(["movie", "tv", "anime"]),
                candidate_predicate,
            )
            .distinct()
            .order_by(MediaItem.id)
            .limit(batch_size)
        )
        media_ids = [row[0] for row in result.all() if row[0]]
        if not media_ids:
            break
        last_id = media_ids[-1]

        throttled = False
        for media_id in media_ids:
            # One title per transaction, so its row lock and the rate limit buckets are held only for its lookup.
            media_item = await db.get(
                MediaItem,
                media_id,
                with_for_update={"skip_locked": True},
                populate_existing=True,
            )
            if media_item is None:
                # Gone, or another worker holds it. A later run takes it up.
                continue
            placeholder = is_watch_state_placeholder(media_item)
            poster_lookup = not media_item.poster_url and bool(
                await db.scalar(
                    select(
                        exists().where(
                            WatchlistItem.media_item_id == media_item.id,
                            WatchlistItem.status.not_in(WATCHLIST_TERMINAL_STATUSES),
                        )
                    )
                )
            )
            targeted_lookup = placeholder or poster_lookup
            refresh_episodes = tmdb_override is not None and _should_refresh_episode_list(
                media_item,
                episode_refresh_cutoff,
                tmdb_required=tmdb_required,
                force_episode_refresh=force_episode_refresh,
            )
            watched = False
            if not targeted_lookup or refresh_episodes:
                watched = bool(
                    await db.scalar(
                        select(
                            or_(
                                direct_ids.where(WatchedItem.media_item_id == media_id).exists(),
                                episode_ids.where(EpisodeItem.show_media_item_id == media_id).exists(),
                            )
                        )
                    )
                )
            if (
                provider_overrides
                and (targeted_lookup or watched)
                and not (targeted_lookup and missed_recently(media_item, now))
                and _should_refresh_media_metadata(media_item, tmdb_required)
                and not await _lookup_queued(db, media_item.id)
            ):
                if (
                    targeted_lookup
                    or force_metadata_refresh
                    or _should_sample_media_item(
                        media_item,
                        now,
                        metadata_refresh_delta,
                        METADATA_BACKFILL_SAMPLE_RATE,
                    )
                ):
                    outcome = LookupOutcome(budgeted=True)
                    await enrich_watched_metadata(
                        db,
                        user_id,
                        media_item,
                        None,
                        provider_overrides=provider_overrides,
                        use_overrides_only=use_overrides_only,
                        outcome=outcome,
                    )
                    if targeted_lookup:
                        settle_metadata_lookup(media_item, outcome, now, require_poster=poster_lookup)
                    elif outcome.retry_at is None:
                        media_item.metadata_refreshed_at = now
                    if outcome.retry_at is not None:
                        throttled = True
            if (
                not throttled
                and watched
                and refresh_episodes
                and tmdb_override is not None
                and not episode_backfill_pending(media_item)
            ):
                await backfill_show_episodes(
                    db,
                    user_id,
                    media_item,
                    provider_override=tmdb_override,
                )
            await db.commit()
            if throttled:
                break

        await extend_scheduled_job(db, job, METADATA_BACKFILL_LEASE)
        if throttled:
            logger.info("Metadata backfill stopped at the provider rate limit. The next run continues from the start")
            return

    # On a normal-first turn, retries can still use whatever quota remains.
    if tmdb_required and tmdb_override is not None and not retries_first:
        await _resume_episode_backfills(db, user_id, batch_size, job, now, tmdb_override, allow_failed_seasons=True)


async def _take_episode_retry_turn(db: AsyncSession, job: ScheduledJob, now: datetime) -> bool:
    """Alternate priority even when a single call takes the whole bucket."""
    # The parent job's lease owns this subordinate schedule. A queued retry
    # turn runs first on the next invocation; a consumed turn is unscheduled.
    name = f"{job.name}:episode_retry_turn"
    turn = await db.get(ScheduledJob, name, with_for_update=True, populate_existing=True)
    retries_first = turn is not None and turn.next_run_at is not None
    if turn is None:
        turn = ScheduledJob(name=name)
        db.add(turn)
    turn.next_run_at = None if retries_first else now
    await db.commit()
    return retries_first


async def _resume_episode_backfills(
    db: AsyncSession,
    user_id: str,
    batch_size: int,
    job: ScheduledJob,
    now: datetime,
    provider: EpisodeMetadataProvider,
    *,
    allow_failed_seasons: bool,
) -> None:
    """Resume checkpointed seasons oldest first across runs."""
    after = None
    while True:
        stmt = (
            select(MediaItem.id, MediaItem.updated_at)
            .where(episode_backfill_due_clause(now), MediaItem.updated_at < now)
            .order_by(MediaItem.updated_at, MediaItem.id)
            .limit(batch_size)
        )
        if after is not None:
            last_id, last_update = after
            stmt = stmt.where(
                or_(
                    MediaItem.updated_at > last_update,
                    and_(MediaItem.updated_at == last_update, MediaItem.id > last_id),
                )
            )
        rows = (await db.execute(stmt)).all()
        if not rows:
            return
        after = rows[-1]
        for media_id, _ in rows:
            media = await db.get(MediaItem, media_id, with_for_update={"skip_locked": True}, populate_existing=True)
            if media is not None and episode_backfill_pending(media):
                await backfill_show_episodes(
                    db, user_id, media, provider_override=provider, allow_failed_seasons=allow_failed_seasons
                )
            await db.commit()
        await extend_scheduled_job(db, job, METADATA_BACKFILL_LEASE)


async def _lookup_queued(db: AsyncSession, media_item_id: str) -> bool:
    """Whether a metadata_update job is waiting for or running on the title, which the backfill leaves to it."""
    job_id = await db.scalar(
        select(OutboxJob.id)
        .where(
            OutboxJob.job_type == "metadata_update",
            OutboxJob.status.in_(ACTIVE_OUTBOX_STATUSES),
            OutboxJob.payload["media_item_id"].as_string() == media_item_id,
        )
        .limit(1)
    )
    return job_id is not None


async def _is_tmdb_required(db: AsyncSession) -> bool:
    result = await db.execute(
        select(Integration.id, Integration.config, IntegrationSecret.integration_id)
        .outerjoin(IntegrationSecret, IntegrationSecret.integration_id == Integration.id)
        .where(Integration.provider == "tmdb")
    )
    for integration_id, config, secret_id in result.all():
        if not integration_id or not isinstance(config, dict):
            continue
        if not config.get("enabled"):
            continue
        if secret_id:
            return True
    return False


async def _load_background_provider_overrides(
    db: AsyncSession,
) -> dict[str, MetadataProvider]:
    overrides: dict[str, MetadataProvider] = {}
    for name in ("tmdb", "tvdb", "imdb", "kitsu", "myanimelist", "anilist"):
        provider = await load_random_provider(db, name)
        if provider:
            overrides[name] = provider
    return overrides


def _should_refresh_media_metadata(media_item: MediaItem, tmdb_required: bool) -> bool:
    if is_watch_state_placeholder(media_item):
        return True
    missing_imdb = not media_item.imdb_id
    missing_tvdb = not media_item.tvdb_id
    missing_tmdb = tmdb_required and not media_item.tmdb_id
    poster_missing = not media_item.poster_url
    return missing_imdb or missing_tvdb or missing_tmdb or poster_missing


def _should_refresh_episode_list(
    media_item: MediaItem,
    cutoff: datetime,
    *,
    tmdb_required: bool,
    force_episode_refresh: bool,
) -> bool:
    if force_episode_refresh:
        return tmdb_required and media_item.media_type in {"tv", "anime"}
    if not tmdb_required:
        return False
    if media_item.media_type not in {"tv", "anime"}:
        return False

    updated_at = media_item.updated_at
    if not updated_at:
        return True
    return updated_at < cutoff


def _missing_metadata_predicate(tmdb_required: bool):
    predicates = [
        watch_state_placeholder_clause(),
        MediaItem.imdb_id.is_(None),
        MediaItem.tvdb_id.is_(None),
        MediaItem.poster_url.is_(None),
    ]
    if tmdb_required:
        predicates.append(MediaItem.tmdb_id.is_(None))
    return or_(*predicates)


def _episode_refresh_predicate(tmdb_required: bool, cutoff: datetime):
    if not tmdb_required:
        return None
    return and_(
        MediaItem.media_type.in_(["tv", "anime"]),
        or_(MediaItem.updated_at.is_(None), MediaItem.updated_at < cutoff),
    )


def _select_background_user_id(provider_overrides: dict[str, MetadataProvider]) -> str:
    for provider in provider_overrides.values():
        return provider.context.user_id
    return "system"


def _should_sample_media_item(
    media_item: MediaItem,
    now: datetime,
    refresh_delta: timedelta,
    sample_rate: float,
) -> bool:
    last_refresh = media_item.metadata_refreshed_at or media_item.created_at or now
    age = now - last_refresh if now >= last_refresh else timedelta(0)
    if refresh_delta.total_seconds() <= 0:
        weight = 1.0
    else:
        over_delta = age - refresh_delta if age > refresh_delta else timedelta(0)
        weight = 1.0 + (over_delta.total_seconds() / refresh_delta.total_seconds())
    probability = min(1.0, sample_rate * weight)
    return random.random() < probability  # noqa: S311 - sampling, not security
