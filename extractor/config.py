"""Settings loaded from environment variables (and a local .env file)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

STATS_RANGES = (
    "this_week",
    "this_month",
    "this_year",
    "week",
    "month",
    "quarter",
    "year",
    "half_yearly",
    "all_time",
)


class ConfigError(RuntimeError):
    pass


@dataclass(frozen=True)
class Settings:
    contact: str
    token: str | None
    stats_range: str
    top_n: int
    landing_dir: Path
    state_dir: Path
    volume_path: str | None
    state_volume_path: str | None = None

    @property
    def watermarks_path(self) -> Path:
        return self.state_dir / "watermarks.json"

    @classmethod
    def from_env(cls) -> Settings:
        load_dotenv()
        contact = os.getenv("LISTENBRAINZ_CONTACT")
        if not contact:
            raise ConfigError(
                "Missing LISTENBRAINZ_CONTACT: an email or URL ListenBrainz can reach you at "
                "(sent in the User-Agent, which ListenBrainz requires)"
            )
        stats_range = os.getenv("LISTENBRAINZ_RANGE", "week")
        if stats_range not in STATS_RANGES:
            raise ConfigError(f"LISTENBRAINZ_RANGE must be one of: {', '.join(STATS_RANGES)}")
        return cls(
            contact=contact,
            token=os.getenv("LISTENBRAINZ_TOKEN") or None,
            stats_range=stats_range,
            top_n=int(os.getenv("LISTENBRAINZ_TOP_N", "100")),
            landing_dir=Path(os.getenv("LANDING_DIR", "data/landing")),
            state_dir=Path(os.getenv("STATE_DIR", "state")),
            volume_path=os.getenv("DATABRICKS_VOLUME_PATH") or None,
            state_volume_path=os.getenv("DATABRICKS_STATE_PATH") or None,
        )
