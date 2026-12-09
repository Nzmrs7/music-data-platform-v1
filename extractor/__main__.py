"""CLI entry point.

python -m extractor run                   # all entities
python -m extractor run --entities top_artists artists
python -m extractor run --upload          # extract, then push to the Databricks volume
python -m extractor upload                # push any pending files only
python -m extractor state pull|push       # sync watermarks with the Databricks volume
"""

from __future__ import annotations

import argparse
import logging
import sys

from .config import ConfigError, Settings
from .remote_state import pull_state, push_state
from .run import ALL_ENTITIES
from .run import main as run_main
from .upload import upload_pending


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="extractor", description="ListenBrainz extractor")
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)
    run_p = sub.add_parser("run", help="Extract data from ListenBrainz to the landing folder")
    run_p.add_argument("--entities", nargs="+", choices=ALL_ENTITIES, default=list(ALL_ENTITIES))
    run_p.add_argument("--upload", action="store_true")
    sub.add_parser("upload", help="Upload pending landed files to Databricks")
    state_p = sub.add_parser("state", help="Sync the watermark file with the Databricks volume")
    state_p.add_argument("action", choices=["pull", "push"])

    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
    )

    try:
        settings = Settings.from_env()
        if args.command == "state":
            if not settings.state_volume_path:
                raise ConfigError("Set DATABRICKS_STATE_PATH to sync state")
            if args.action == "pull":
                pull_state(settings.state_volume_path, settings.watermarks_path)
            else:
                push_state(settings.watermarks_path, settings.state_volume_path)
            return 0
        wants_upload = args.command == "upload" or args.upload
        if wants_upload and not settings.volume_path:
            raise ConfigError("Set DATABRICKS_VOLUME_PATH to upload")
        if args.command == "run":
            run_main(settings, tuple(args.entities))
        if wants_upload:
            upload_pending(settings.landing_dir, settings.volume_path)
    except ConfigError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
