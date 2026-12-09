# Music Data Platform

An end-to-end data engineering project: ListenBrainz API → Databricks (bronze / silver / gold) → dashboard / API.

| Phase | Status |
|---|---|
| 1. Extraction (local Python) | ✅ Done |
| 2. Bronze (Auto Loader) | ✅ Done |
| 3. Silver (clean + MERGE) | ✅ Done |
| 4. Gold (star schema) | ✅ Done |
| 5. Orchestration + data quality | ✅ Done |
| 6. CI/CD (GitHub Actions + Asset Bundles) | ✅ Done |
| 7. Consumption (Databricks dashboard / FastAPI) | ⏳ Dashboard built |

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
pytest -q        # 85 tests; HTTP mocked with `responses`, no network needed
                 # (the 25 Spark tests need `pip install -e ".[dev,spark]"` and Java; skipped otherwise)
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

---

## Phase 2: Bronze

`src/bronze/ingest_bronze.py` is a Databricks notebook (source format). It turns the uploaded files into one bronze Delta table per entity: `<catalog>.bronze.<entity>`.

### Unity Catalog layout

```
music                      catalog
├── raw
│   ├── landing            volume: files uploaded by the extractor
│   └── checkpoints        volume: Auto Loader progress (created by the notebook)
├── bronze                 one table per entity
├── silver
└── gold
```

### How it works

- **Auto Loader** (`cloudFiles`) reads each entity folder in the landing volume. Its checkpoint records which files are done, so every file is ingested exactly once, however often the notebook runs.
- **`trigger(availableNow=True)`** processes everything new, then stops, so it runs as an ordinary batch job (it suits serverless compute).
- **One row per landed file** (`wholetext`), with these columns:

  | Column | Meaning |
  |---|---|
  | `run_id`, `entity`, `page`, `extracted_at` | From the extractor's envelope |
  | `payload` | The raw API response, as a JSON string |
  | `source_file`, `source_modified_at` | Which file in the volume it came from |
  | `ingest_date` | Parsed from the `ingest_date=` folder |
  | `bronze_loaded_at` | When bronze loaded it |

- **No schema inference in bronze.** Payload shapes differ per entity and include keys Delta can't use as column names (e.g. `"free streaming"` in artist metadata). Bronze stores the payload as-is, and silver parses each entity with an explicit schema. Stats payloads are the full API response, so their rows are at `$.payload.<list_key>`.
- **Entities are discovered from the landing folders.** A new extractor entity needs no change here.
- **Data-quality gate:** the run fails if any bronze row lacks envelope metadata or a payload, so malformed files never reach silver.

### Run it

1. Upload new files: `python -m extractor run --upload` (or `python -m extractor upload`).
2. In Databricks, open the notebook from this repo via a **Git folder** (Workspace → Create → Git folder → this repo's URL).
3. Attach to **serverless** compute and **Run all**. The `catalog` widget defaults to `music`.

The `to_bronze` transform was checked locally against real extractor output with PySpark. Auto Loader itself only runs in Databricks.

---

## Phase 3: Silver

`src/silver/build_silver.py` (a notebook) loads silver; the parsing lives in `src/silver/silver_transforms.py`, a plain module unit-tested with local PySpark (`tests/spark/`).

### Tables (`<catalog>.silver`)

| Table | Grain (one row = …) | Natural key | From bronze |
|---|---|---|---|
| `chart_entries` | an item in a ranked chart snapshot | chart, range, snapshot, rank | `top_artists`, `top_recordings`, `top_release_groups`, `top_releases` |
| `daily_listens` | one day | listen_date | `listening_activity` |
| `era_listens` | a release year in one stats period | range, period, release_year | `era_activity` |
| `artist_weekday_listens` | an artist in one time unit, per period | range, period, artist_key, time_unit | `artist_evolution_activity` |
| `artist_country_listens` | an artist country, per period | range, period, country | `artist_map` |
| `artists` | an artist (latest attributes) | artist_mbid | `artists` |
| `artist_tags` | an artist and one tag | artist_mbid, tag | `artists` |

### How it loads

1. **Incremental:** reads only bronze rows newer than the latest `_bronze_loaded_at` the silver table already holds, per source entity.
2. **Explicit schemas** for every payload, with no inference.
3. **De-duplicates** within the batch (one row per key, newest snapshot first), then **MERGEs** on the natural key. Existing rows are only updated by a *newer* snapshot, so an older one landing late can't overwrite fresh data.
4. **Checks:** null or duplicate keys fail the run.

### Data-quality handling

| Issue (seen in live data) | Handling |
|---|---|
| `era_activity` has future release years (2027, 2029) | Kept, flagged `is_future_year`, and counted in the run report |
| Same artist MBID under different spellings ("Jin" / "JIN") | Summed per MBID; the spelling with the most listens becomes the name; `name_variants` records how many were merged |
| Entries without an MBID | Charts keep them (`item_mbid` null); weekday listens fall back to `name:<artist name>` as the key |
| A day still in progress when stats were calculated | `is_provisional`; a later snapshot replaces it via MERGE |
| Tag variants ("K-Pop", "k-pop ") | Normalised to one tag, votes added |

---

## Phase 4: Gold

`src/gold/build_gold.py` (a notebook) builds the star schema; every model's SQL lives in `src/gold/gold_models.py` and is tested end to end on local Spark (`tests/spark/test_gold_models.py`).

### Star schema (`<catalog>.gold`)

```
                     dim_date
                        │
 dim_genre ── bridge_artist_genre ── dim_artist
                        │                │
              fact_chart_entry ──────────┤
              fact_artist_weekday_listens┘
              fact_daily_listens, fact_era_listens, fact_artist_country_listens (→ dim_date)
```

| Table | Grain | Notes |
|---|---|---|
| `dim_date` | one calendar day | Full years covering all data; ISO weekday, weekend flag |
| `dim_artist` | one artist | Enriched attributes and primary genre; also artists known only by name; an `Unknown artist` member (key −1) |
| `dim_genre` | one MusicBrainz genre | Only tags MusicBrainz recognises as genres |
| `bridge_artist_genre` | artist × genre | Many-to-many; `weight` sums to 1 per artist, so genre totals don't double-count |
| `fact_chart_entry` | item × chart snapshot | `rank`, `listen_count`, `previous_rank`, `rank_change`, `is_new_entry` (vs the previous period's final snapshot) |
| `fact_daily_listens` | day | `listen_count`, 7-day rolling average, `is_provisional` |
| `fact_era_listens` | release year × period | `share_of_period` excludes future years |
| `fact_artist_weekday_listens` | artist × weekday × period | Spelling variants already merged in silver |
| `fact_artist_country_listens` | artist country × period | `share_of_period` |

**Marts** (views): `mart_latest_top_artists`, `mart_genre_share`, `mart_weekday_pattern`, `mart_decade_listens`.

### Design decisions

- **Surrogate keys are deterministic hashes** (`xxhash64`) of natural keys. They're stable across full rebuilds, and facts compute them without a lookup join. Artists without an MBID are keyed by normalised name.
- **Full rebuild** with `CREATE OR REPLACE`. Gold is small, and a full rebuild is always consistent with silver. Delta time travel keeps previous builds.
- **Integrity checks fail the run:** dimension keys must be unique, and every fact and bridge key must match a dimension row.

---

## Phase 5: Orchestration

A daily GitHub Actions workflow (`.github/workflows/pipeline.yml`) runs the whole pipeline with no laptop involved:

```
GitHub Actions (17:23 UTC daily, or "Run workflow")
 ├─ extract:   state pull → extract from ListenBrainz → upload to volume → state push
 └─ transform: run Databricks job: bronze → silver → gold
```

- **The Databricks job is code** (`databricks.yml`, a Databricks Asset Bundle): three serverless notebook tasks with dependencies, one retry each, failure emails, and at most one run at a time. CI deploys it after every green push to `main` (Phase 6).
- **State lives in a volume** (`/Volumes/music/raw/state/watermarks.json`), because GitHub runners are thrown away after each run. State is pushed only after a successful upload: a failed run leaves the watermarks where they were, so the next run fetches the same data again (at-least-once; silver dedupes).
- **No overlapping runs:** a `concurrency` group in GitHub and `max_concurrent_runs: 1` in Databricks.
- **Secrets** (`DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `LISTENBRAINZ_CONTACT`, optional `LISTENBRAINZ_TOKEN`) are GitHub repository secrets, never in the repo.
- **Monitoring:** a failed step fails the workflow (GitHub emails you); a failed task fails the job (Databricks emails you); the data checks in each notebook fail the run on bad data.

---

## Phase 6: CI/CD

`.github/workflows/ci.yml` runs on every push and pull request:

| Check | What it catches |
|---|---|
| `lint` | Style problems and common bugs (`ruff check`, `ruff format --check`) |
| `test` | All tests, **including the Spark tests** for silver and gold (the runner installs Java and PySpark) |
| `validate` | Mistakes in `databricks.yml` (`databricks bundle validate`), before anything is deployed |
| `secret-scan` | Tokens or keys committed by accident, across the whole git history (gitleaks) |
| `deploy` | Only on `main`, only if all four checks pass: `databricks bundle deploy` |

The daily pipeline (Phase 5) only *runs* the job, it never deploys, so only code that passed CI reaches Databricks. `main` is protected: changes arrive through pull requests that must pass CI.

### Authentication

CI authenticates to Databricks with a personal access token stored as a GitHub secret, scoped to `files`, `jobs` and `workspace`, with a 90-day expiry.

---

## Phase 7: Consumption

### Dashboard

`dashboards/music_listening.lvdash.json` is a Databricks AI/BI dashboard over the gold layer, kept in the repo as code:

- **KPIs:** listens in the last 7 days, artists in this week's chart, genres tracked
- **Top artists this week** with country, genre and movement vs last week (▲ ▼ NEW)
- **Genre share** of this week's top artists (listens split across each artist's genres by the bridge table's weights)
- **Daily listens** with the 7-day rolling average
- **Listens by day of week**, **by release decade**, and **by artist country**

Every dataset query is tested in CI (`tests/spark/test_dashboard.py`): it runs against gold tables built from test data, and every chart is checked to use only columns its query returns.

To install: in Databricks, **Dashboards → Create (arrow) → Import dashboard from file**, choose the file, pick the SQL warehouse, then **Publish**.