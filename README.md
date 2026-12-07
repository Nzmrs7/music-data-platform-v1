# Music Data Platform

An end-to-end data engineering project: ListenBrainz API → Databricks (bronze / silver / gold) → dashboard / API.

| Phase | Status |
|---|---|
| 1. Extraction (local Python) | ✅ Done |
| 2. Bronze (Auto Loader) | ⏳ Next |
| 3. Silver (clean + MERGE) | — |
| 4. Gold (star schema) | — |
| 5. Orchestration + data quality | — |
| 6. CI/CD (GitHub Actions + Asset Bundles) | — |
| 7. Consumption (Databricks dashboard / FastAPI) | — |

---

## Phase 1: Extraction

A small Python package (`extractor/`) that pulls raw JSON from the [ListenBrainz API](https://listenbrainz.readthedocs.io/en/latest/users/api/index.html) and lands it as files, ready for Databricks to ingest. ListenBrainz is an open, non-profit listening-data service run by MetaBrainz. Its public statistics need no API key.

### What it extracts

All nine public sitewide statistics, plus artist enrichment. Each is described once in `STATS` (`extract.py`), and one function loads them all.

**Ranked lists**, paged with `count`/`offset` up to `LISTENBRAINZ_TOP_N`. Their artist MBIDs are queued for enrichment.

| Entity | Endpoint (`/1/stats/sitewide/...`) | One row is |
|---|---|---|
| `top_artists` | `artists` | an artist and its listen count |
| `top_recordings` | `recordings` | a track |
| `top_release_groups` | `release-groups` | an album, across all its editions |
| `top_releases` | `releases` | a specific edition of an album |

**Single responses**, where one request returns the whole result:

| Entity | Endpoint | One row is |
|---|---|---|
| `listening_activity` | `listening-activity` | total listens in one day (for week ranges) |
| `era_activity` | `era-activity` | listens to music released in one year |
| `artist_activity` | `artist-activity` | an artist's listens, with per-album counts nested |
| `artist_evolution_activity` | `artist-evolution-activity` | an artist's listens in one time unit (e.g. weekday) |
| `artist_map` | `artist-map` | a country: artist count, listens, and its artists |

**Enrichment:**

| Entity | Endpoint | Load pattern |
|---|---|---|
| `artists` | `GET /1/metadata/artist/` | Batched enrichment (area, type, begin year, tags) for artist MBIDs queued by the ranked charts |

Every statistic is landed only when ListenBrainz has recalculated it (`last_updated` moved), with its own watermark per entity and range.

### Why ListenBrainz

The source changed three times while this project was being built, and the design kept each change contained to two files:
- **Spotify** cut new apps off from charts and many endpoints in 2024, then restricted Development Mode further in 2026.
- **Last.fm** began requiring a paid Pro subscription for API keys from 1 December 2026.
- **ListenBrainz** is open data with no key for public statistics.

Only `client.py` and `extract.py` are source-specific.

### Engineering features

All retry, backoff and throttling logic lives once in `http.py` (`ApiClient`). The ListenBrainz client only defines its headers, how it reports errors, and how it signals rate limits.

- **Rate limiting, both proactive and reactive.** ListenBrainz advertises its limits on every response (`X-RateLimit-Remaining`, `X-RateLimit-Reset-In`).
  - When the window is used up, the client pauses before the next call instead of waiting to be rejected.
  - On a 429 it waits exactly `Reset-In` seconds, plus a 1-second margin.
  - Baseline pacing is one call per second, as ListenBrainz asks.
- **Identification:** every request sends a `User-Agent` with the app name and your contact address, which ListenBrainz requires. An optional user token (`LISTENBRAINZ_TOKEN`) is sent for higher limits.
- **Retries:**
  - 5xx and network errors use exponential backoff with jitter, up to a maximum number of retries.
  - Other 4xx errors fail fast, using the message from ListenBrainz's `{"code", "error"}` body.
- **204 handling:** a 204 means "statistics not calculated yet". It's treated as an empty result, not an error.
- **Non-JSON 200s:** a 200 whose body isn't JSON is usually a proxy, maintenance or bot-protection page. It's retried, and if it persists, the error reports the content type and the start of the body. The first real run hit exactly this.
- **Watermark from the source:** each stats response carries `last_updated`. If it hasn't moved since the last run, the snapshot is unchanged and nothing is landed.
- **Consistent snapshots:** all pages of a chart are fetched first and must share the same `last_updated`. If the stats were recalculated mid-paging, nothing is written and the next run retries. This prevents landing a snapshot stitched together from two different charts.
- **Incremental enrichment through a persistent queue:**
  - When a chart is landed, its artist MBIDs go into `artists.pending` in state. This happens in the same step that moves the chart's watermark, so one is never saved without the other.
  - Enrichment works through that queue in batches of 50, moving each batch to `artists.fetched` as it completes.
  - If enrichment fails, the queue survives. The next run finishes it even though the charts are now "unchanged" and won't be re-landed. That was a real bug, found on the first live run, and a regression test now covers it.
  - MBIDs with no metadata are marked fetched, so they aren't requested forever. Entries without an MBID are skipped.
- **State:** written atomically and saved after every entity, including one that fails partway, so data already landed is never fetched again.
- **Delivery semantics:** at-least-once. Silver deduplicates on natural keys, e.g. chart + range + `last_updated` + rank.
- **Raw landing format:** one file per API page, wrapped in an envelope with lineage metadata:
  ```
  data/landing/<entity>/ingest_date=YYYY-MM-DD/<run_id>_<page>.json
  {"_meta": {"run_id", "entity", "page", "extracted_at"}, "payload": <raw API response>}
  ```
- **Upload:** an outbox pattern. Pending files are uploaded to a Unity Catalog volume, then moved to `data/uploaded/`. Interrupted uploads simply resume on the next run.

### Known limitations

- Sitewide stats only change when ListenBrainz recalculates them, so most runs will correctly land nothing.
- `artist_mbid` can be null, and ListenBrainz may list the same name both with and without an MBID. Silver needs to handle both cases.
- Data-quality issues seen in live data, for silver to handle:
  - `era_activity` includes future release years (e.g. 2027, 2029).
  - The same artist MBID can appear under different spellings (e.g. "Jin" / "JIN", "j‐hope" / "j-hope"), so silver must aggregate by MBID, not by name.
  - `artist_activity` returns `artist_mbid: null`, so it joins to artists by name only.
- If a response ever lacks `last_updated`, it's landed anyway (without change detection) and a warning is logged.
- The latest `listening_activity` bucket can still be filling up. Silver should treat it as provisional until a later snapshot supersedes it.
- ListenBrainz's user base differs from the big streaming services. Present these as ListenBrainz listening trends, not global charts.
- `ingest_date` partitions use UTC.

### Setup

```bash
python -m venv .venv
source .venv/Scripts/activate    # Git Bash on Windows; macOS/Linux: source .venv/bin/activate
pip install -e ".[dev]"
cp .env.example .env             # then set LISTENBRAINZ_CONTACT (your email or a URL)
python -m extractor run
```

No account or key is needed. Optionally, create a ListenBrainz account and put its user token in `LISTENBRAINZ_TOKEN` for higher rate limits.

```bash
python -m extractor run                          # all entities
python -m extractor run --entities top_artists   # just one
python -m extractor run --upload                 # extract + upload to Databricks
```

### Tests

```bash
pytest -q        # 60 tests, all HTTP mocked with `responses`; no network needed
ruff check .
```

The tests cover:
- retry, backoff and give-up behaviour;
- 4xx errors failing fast;
- ListenBrainz rate-limit headers, both the proactive pause and the 429 wait;
- 204 handling, the User-Agent and the token;
- non-JSON and empty 200 responses;
- the watermark skip and the mid-paging consistency check;
- batched enrichment from the persistent queue, including recovery after a failed run;
- partial-failure state handling, atomic state writes and upload resumption.

### Project layout

```
extractor/
  http.py      shared ApiClient: retries, backoff, throttling, pauses
  client.py    ListenBrainz client: headers, rate-limit signals, 204, error body
  extract.py   sitewide chart snapshots + incremental artist enrichment
  writer.py    raw landing files with lineage envelope
  state.py     atomic state store
  upload.py    Unity Catalog volume upload (outbox pattern)
  run.py       entity registry + one run
  __main__.py  CLI
tests/unit/    pytest suite
```
