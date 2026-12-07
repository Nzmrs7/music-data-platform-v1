"""Writes raw API pages to the landing zone.

Each API page becomes one JSON file containing an envelope:
    {"_meta": {...lineage...}, "payload": <untouched API response>}

The request is traceable from the file itself: the entity is in the path, and each
ListenBrainz stats payload records its range, offset, count, from_ts/to_ts and last_updated.

Layout (Hive-style partition by ingest date, which Auto Loader can pick up):
    <landing_dir>/<entity>/ingest_date=YYYY-MM-DD/<run_id>_<page:04d>.json
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


class LandingWriter:
    def __init__(self, landing_dir: Path, run_id: str, now: datetime | None = None) -> None:
        self.landing_dir = landing_dir
        self.run_id = run_id
        self._now = now or datetime.now(timezone.utc)
        self.files_written: list[Path] = []

    def write_page(self, entity: str, page_number: int, payload: Any) -> Path:
        folder = self.landing_dir / entity / f"ingest_date={self._now:%Y-%m-%d}"
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f"{self.run_id}_{page_number:04d}.json"
        envelope = {
            "_meta": {
                "run_id": self.run_id,
                "entity": entity,
                "page": page_number,
                "extracted_at": datetime.now(timezone.utc).isoformat(),
            },
            "payload": payload,
        }
        path.write_text(json.dumps(envelope))
        self.files_written.append(path)
        return path
