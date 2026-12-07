"""Entity extractors: what to pull from ListenBrainz and how to load it.

Delivery is at-least-once: a page may be landed twice (e.g. a rerun after a crash
before state was saved). Silver deduplicates on natural keys, so this is safe.

Every public sitewide statistic is described once in STATS, and one function loads
them all. They come in two shapes:
- ranked lists (artists, recordings, release groups, releases): paged with
  count/offset up to TOP_N, and their artist MBIDs are queued for enrichment
- single responses (listening/era/artist activity, artist evolution, artist map):
  one request returns the whole result

Sitewide stats are recalculated periodically and each response carries
`last_updated`. That's our watermark: if it hasn't moved since the last run, the
snapshot is unchanged and nothing is landed. Each entity and range has its own.

Artist MBIDs found in landed charts are queued in state ("artists.pending") in the same
step that saves the chart watermark. Enrichment (`artists`) works from that queue, so if
it fails, the next run still knows which artists are owed, even though the charts it
would have found them in are now "unchanged" and won't be re-landed.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from .client import ListenBrainzClient
from .state import StateStore
from .writer import LandingWriter

log = logging.getLogger(__name__)

PAGE_SIZE = 100
METADATA_BATCH = 50


@dataclass(frozen=True)
class StatSpec:
    path: str  # segment after /1/stats/sitewide/
    list_key: str  # payload key holding the rows
    ranked: bool  # ranked list: paged with count/offset, artists queued for enrichment


# Single source of truth for every public sitewide statistic.
STATS: dict[str, StatSpec] = {
    "top_artists": StatSpec("artists", "artists", ranked=True),
    "top_recordings": StatSpec("recordings", "recordings", ranked=True),
    "top_release_groups": StatSpec("release-groups", "release_groups", ranked=True),
    "top_releases": StatSpec("releases", "releases", ranked=True),
    "listening_activity": StatSpec("listening-activity", "listening_activity", ranked=False),
    "era_activity": StatSpec("era-activity", "era_activity", ranked=False),
    "artist_activity": StatSpec("artist-activity", "artist_activity", ranked=False),
    "artist_evolution_activity": StatSpec(
        "artist-evolution-activity", "artist_evolution_activity", ranked=False
    ),
    "artist_map": StatSpec("artist-map", "artist_map", ranked=False),
}


class StatsChangedDuringPaging(RuntimeError):
    """Stats were recalculated between page requests, so the pages don't belong together."""


@dataclass
class ExtractResult:
    entity: str
    pages: int = 0
    records: int = 0
    unchanged: bool = False


def _artist_mbids(items: list[dict]) -> set[str]:
    """Artist charts carry `artist_mbid`; track/album charts carry an `artist_mbids` list."""
    found = {i.get("artist_mbid") for i in items}
    found |= {m for i in items for m in (i.get("artist_mbids") or [])}
    return {m for m in found if m}  # some entries have no MBID


def _queue_artists(state: StateStore, mbids: set[str]) -> None:
    fetched = set(state.get("artists.fetched", []))
    pending = set(state.get("artists.pending", [])) | (mbids - fetched)
    state.set("artists.pending", sorted(pending))


def _fetch_pages(
    client: ListenBrainzClient, entity: str, spec: StatSpec, stats_range: str, top_n: int
) -> list[dict]:
    """All pages of one consistent snapshot (a single page for non-ranked stats).

    Pages are only kept if they share the first page's `last_updated`; otherwise the
    stats were recalculated mid-paging and we'd be stitching two different results.
    """
    url = f"/1/stats/sitewide/{spec.path}"
    if not spec.ranked:
        body = client.get(url, {"range": stats_range})
        return [body] if (body.get("payload") or {}).get(spec.list_key) else []

    pages: list[dict] = []
    for offset in range(0, top_n, PAGE_SIZE):
        count = min(PAGE_SIZE, top_n - offset)
        body = client.get(url, {"range": stats_range, "count": count, "offset": offset})
        payload = body.get("payload") or {}
        items = payload.get(spec.list_key, [])
        if not items:
            break  # 204 (not calculated yet) or past the end
        if pages and payload.get("last_updated") != pages[0]["payload"].get("last_updated"):
            raise StatsChangedDuringPaging(f"{entity} was recalculated while paging; rerun")
        pages.append(body)
        if len(items) < count:
            break
    return pages


def extract_sitewide_stats(
    client: ListenBrainzClient,
    writer: LandingWriter,
    state: StateStore,
    entity: str,
    stats_range: str = "week",
    top_n: int = 100,
) -> ExtractResult:
    """Land one snapshot of a sitewide statistic, if it changed since the last run."""
    spec = STATS[entity]
    result = ExtractResult(entity)
    pages = _fetch_pages(client, entity, spec, stats_range, top_n)
    if not pages:
        log.info("%s: no statistics available for range=%s", entity, stats_range)
        return result

    watermark_key = f"{entity}.{stats_range}.last_updated"
    last_updated = pages[0]["payload"].get("last_updated")
    if last_updated is None:
        log.warning("%s: response has no last_updated; landing it without change detection", entity)
    elif last_updated <= state.get(watermark_key, 0):
        result.unchanged = True
        log.info("%s: unchanged since last run (last_updated=%s)", entity, last_updated)
        return result

    mbids: set[str] = set()
    for page_no, body in enumerate(pages, start=1):
        writer.write_page(entity, page_no, body)
        items = body["payload"][spec.list_key]
        result.records += len(items)
        if spec.ranked:
            mbids |= _artist_mbids(items)
    result.pages = len(pages)
    # Only after every page is safely written: move the watermark and queue the artists
    # together, so neither can be recorded without the other.
    if last_updated is not None:
        state.set(watermark_key, last_updated)
    if mbids:
        _queue_artists(state, mbids)
    log.info("%s: %d rows (range=%s)", entity, result.records, stats_range)
    return result


def extract_artists(
    client: ListenBrainzClient, writer: LandingWriter, state: StateStore
) -> ExtractResult:
    """Enrich every queued artist, METADATA_BATCH MBIDs per request.

    After each batch, its MBIDs move from "artists.pending" to "artists.fetched", so a
    failure part-way only leaves the unfinished batches queued for the next run. MBIDs
    the API has no data for are marked fetched too, so they aren't requested forever.
    """
    result = ExtractResult("artists")
    fetched = set(state.get("artists.fetched", []))
    pending = sorted(set(state.get("artists.pending", [])) - fetched)
    total = len(pending)
    while pending:
        batch, pending = pending[:METADATA_BATCH], pending[METADATA_BATCH:]
        body = client.get("/1/metadata/artist/", {"artist_mbids": ",".join(batch), "inc": "tag"})
        items = body if isinstance(body, list) else []
        if items:
            result.pages += 1
            result.records += len(items)
            writer.write_page(result.entity, result.pages, items)
        fetched.update(batch)
        state.set("artists.fetched", sorted(fetched))
        state.set("artists.pending", pending)
    log.info("artists: enriched %d of %d queued", result.records, total)
    return result
