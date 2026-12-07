"""Uploads landed files to a Databricks Unity Catalog volume.

Uses an outbox pattern: files in <landing_dir> are pending; after a successful
upload each file is moved to <landing_dir>/../uploaded/ keeping the same relative path.
A crash mid-run just means the remaining files are retried next time, and
`overwrite=True` makes re-uploading the same file harmless.
"""

from __future__ import annotations

import logging
import shutil
from pathlib import Path

log = logging.getLogger(__name__)


def upload_pending(landing_dir: Path, volume_path: str, workspace_client=None) -> int:
    if workspace_client is None:
        from databricks.sdk import WorkspaceClient

        workspace_client = WorkspaceClient()

    archive_dir = landing_dir.parent / "uploaded"
    files = sorted(p for p in landing_dir.rglob("*.json") if p.is_file())
    for path in files:
        rel = path.relative_to(landing_dir).as_posix()
        target = f"{volume_path.rstrip('/')}/{rel}"
        with path.open("rb") as fh:
            workspace_client.files.upload(target, fh, overwrite=True)
        dest = archive_dir / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(path), dest)
        log.debug("Uploaded %s", target)
    log.info("Uploaded %d file(s) to %s", len(files), volume_path)
    return len(files)
