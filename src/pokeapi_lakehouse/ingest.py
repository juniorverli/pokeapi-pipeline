"""Run the PokeAPI -> Parquet pipeline.

    uv run pokeapi-ingest                # everything (~1,350 Pokemon, ~540 chains)
    uv run pokeapi-ingest --limit 20     # small subset
    POKEAPI_LIMIT=20 uv run pokeapi-ingest

Destination, bucket and credentials come from dlt's configuration
(``.dlt/config.toml``, ``.dlt/secrets.toml`` or ``DESTINATION__FILESYSTEM__*``
environment variables).
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Sequence

import dlt
import requests

from pokeapi_lakehouse.source import BASE_URL, pokeapi_source

DATASET_NAME = "pokeapi"


def parse_limit(value: str | int | None) -> int | None:
    """``None``, ``""``, ``0`` and ``all`` mean "no limit"."""
    if value is None:
        return None
    text = str(value).strip().lower()
    if text in {"", "0", "all", "none"}:
        return None
    limit = int(text)
    if limit < 0:
        raise ValueError("limit must be positive")
    return limit


def run(
    pokemon_limit: int | None = None,
    evolution_limit: int | None = None,
    destination=None,
    dataset_name: str = DATASET_NAME,
    base_url: str = BASE_URL,
    session: requests.Session | None = None,
    pipelines_dir: str | None = None,
):
    """Extract, normalise and load. Returns dlt's ``LoadInfo``."""
    pipeline = dlt.pipeline(
        pipeline_name="pokeapi_lakehouse",
        destination=destination or "filesystem",
        dataset_name=dataset_name,
        pipelines_dir=pipelines_dir,
    )
    source = pokeapi_source(
        pokemon_limit=pokemon_limit,
        evolution_limit=evolution_limit,
        base_url=base_url,
        session=session,
    )
    info = pipeline.run(source, loader_file_format="parquet")
    info.raise_on_failed_jobs()
    return info


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--limit",
        default=os.getenv("POKEAPI_LIMIT"),
        help="Fetch only the first N Pokemon and N evolution chains "
        "(default: POKEAPI_LIMIT, or everything).",
    )
    args = parser.parse_args(argv)
    limit = parse_limit(args.limit)
    info = run(pokemon_limit=limit, evolution_limit=limit)
    print(info)
    return 0


if __name__ == "__main__":
    sys.exit(main())
