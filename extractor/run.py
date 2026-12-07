"""Orchestrates one extraction run across the selected entities."""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone

from .client import ListenBrainzClient
from .config import Settings
from .extract import STATS, ExtractResult, extract_artists, extract_sitewide_stats
from .state import StateStore
from .writer import LandingWriter

log = logging.getLogger(__name__)


@dataclass
class RunContext:
    client: ListenBrainzClient
    writer: LandingWriter
    state: StateStore
    stats_range: str = "week"
    top_n: int = 100


def _stats(entity: str) -> Callable[[RunContext], ExtractResult]:
    return lambda c: extract_sitewide_stats(
        c.client, c.writer, c.state, entity, c.stats_range, c.top_n
    )


# Every sitewide statistic, in STATS order, then `artists` last so it can enrich, in the
# same run, the artist MBIDs the ranked charts just queued.
STEPS: dict[str, Callable[[RunContext], ExtractResult]] = {
    **{entity: _stats(entity) for entity in STATS},
    "artists": lambda c: extract_artists(c.client, c.writer, c.state),
}
ALL_ENTITIES = tuple(STEPS)


def run_extraction(
    ctx: RunContext, entities: tuple[str, ...] = ALL_ENTITIES
) -> list[ExtractResult]:
    """Run entities in registry order. State is saved after each entity, including one that
    fails, so progress already landed is never fetched again."""
    results: list[ExtractResult] = []
    for entity in (e for e in ALL_ENTITIES if e in entities):
        try:
            result = STEPS[entity](ctx)
        finally:
            ctx.state.save()
        results.append(result)
    return results


def main(settings: Settings, entities: tuple[str, ...]) -> None:
    run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:6]}"
    ctx = RunContext(
        client=ListenBrainzClient(settings.contact, settings.token),
        writer=LandingWriter(settings.landing_dir, run_id),
        state=StateStore(settings.watermarks_path),
        stats_range=settings.stats_range,
        top_n=settings.top_n,
    )
    log.info("Run %s starting: %s (range=%s)", run_id, ", ".join(entities), settings.stats_range)
    for r in run_extraction(ctx, entities):
        note = "  (unchanged, skipped)" if r.unchanged else ""
        log.info("  %-26s pages=%-4d records=%d%s", r.entity, r.pages, r.records, note)
    log.info(
        "Run %s done: %d files, %d API calls",
        run_id,
        len(ctx.writer.files_written),
        ctx.client.request_count,
    )
