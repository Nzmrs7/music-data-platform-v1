"""Keeps the watermark file in a Databricks volume, so scheduled runs on throwaway
machines (GitHub Actions) continue where the previous run stopped.

Each run: `state pull` → extract and upload → `state push`. Push runs only if the upload
succeeded; otherwise the remote state stays where it was and the next run fetches the same
data again. That's the at-least-once guarantee: data may arrive twice (silver dedupes it),
but it's never skipped.
"""

from __future__ import annotations

import logging
from pathlib import Path

log = logging.getLogger(__name__)


def _client(workspace_client):
    if workspace_client is not None:
        return workspace_client
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient()


def pull_state(remote_path: str, local_path: Path, workspace_client=None) -> bool:
    """Download the remote state file. Returns False if there isn't one yet (first run)."""
    from databricks.sdk.errors import NotFound

    try:
        response = _client(workspace_client).files.download(remote_path)
    except NotFound:
        log.info("No state at %s yet: starting from scratch", remote_path)
        return False
    local_path.parent.mkdir(parents=True, exist_ok=True)
    local_path.write_bytes(response.contents.read())
    log.info("Pulled state from %s", remote_path)
    return True


def push_state(local_path: Path, remote_path: str, workspace_client=None) -> None:
    with local_path.open("rb") as fh:
        _client(workspace_client).files.upload(remote_path, fh, overwrite=True)
    log.info("Pushed state to %s", remote_path)
