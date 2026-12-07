from __future__ import annotations

import pytest
from responses import matchers

from extractor.client import ListenBrainzClient
from extractor.state import StateStore
from extractor.writer import LandingWriter


@pytest.fixture
def sleeps():
    return []


@pytest.fixture
def client(sleeps):
    return ListenBrainzClient("me@example.com", sleep=sleeps.append, min_interval=0)


@pytest.fixture
def writer(tmp_path):
    return LandingWriter(tmp_path / "landing", run_id="run1")


@pytest.fixture
def state(tmp_path):
    return StateStore(tmp_path / "state" / "watermarks.json")


def stats(kind: str, n: int, offset: int = 0, last_updated: int = 1000, mbid_prefix: str = "m"):
    """A sitewide stats response with `n` items, shaped like the live API."""
    if kind == "artists":
        items = [
            {
                "artist_mbid": f"{mbid_prefix}{offset + i}",
                "artist_name": f"A{offset + i}",
                "listen_count": 100 - i,
            }
            for i in range(n)
        ]
    else:
        items = [
            {
                "artist_mbids": [f"{mbid_prefix}{offset + i}"],
                "artist_name": f"A{offset + i}",
                "track_name": f"T{offset + i}",
                "listen_count": 100 - i,
            }
            for i in range(n)
        ]
    return {
        "payload": {
            kind: items,
            "count": n,
            "offset": offset,
            "range": "week",
            "from_ts": 1,
            "to_ts": 2,
            "last_updated": last_updated,
        }
    }


def q(**params):
    return matchers.query_param_matcher({k: str(v) for k, v in params.items()})
