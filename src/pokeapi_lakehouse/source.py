"""dlt source for the PokeAPI (https://pokeapi.co/docs/v2).

Three REST resources are extracted:

* ``/pokemon``          paginated list, then one detail call per Pokemon
* ``/evolution-chain``  paginated list, then one detail call per chain
* ``/type``             paginated list, then one detail call per type
                        (only the damage relations are kept)

Every list resource is a hidden parent (``selected=False``) feeding a
``@dlt.transformer`` that fetches the detail document. dlt's normaliser turns
the nested JSON into child tables (``pokemon__moves``, ``pokemon__stats``,
``pokemon__types``, ...), so there is no hand-written flattening here.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from datetime import timedelta
from itertools import islice
from pathlib import Path
from typing import Any

import dlt
import requests
import requests_cache
from dlt.sources.helpers.rest_client import RESTClient
from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BASE_URL = "https://pokeapi.co/api/v2"
USER_AGENT = "pokeapi-lakehouse/0.1 (portfolio project; polite client with local cache)"
PAGE_SIZE = 100

# Top-level keys of /pokemon/{id} that are large and not used downstream.
# `sprites` is replaced by a single artwork URL (see `slim_pokemon`).
POKEMON_DROP_KEYS = (
    "sprites",
    "game_indices",
    "held_items",
    "past_abilities",
    "past_types",
    "cries",
    "forms",
    "location_area_encounters",
)


def build_session(
    cache_dir: str | Path | None = None,
    cache_expire: timedelta | None = timedelta(days=30),
    retries: int = 5,
) -> requests.Session:
    """HTTP session with an on-disk response cache and retry with backoff.

    The cache keeps repeated runs (tests, notebook development, re-ingestion)
    from hitting the public API again. Retries cover 429 and 5xx responses and
    honour the ``Retry-After`` header.
    """
    if cache_dir is None:
        session: requests.Session = requests.Session()
    else:
        cache_dir = Path(cache_dir)
        cache_dir.mkdir(parents=True, exist_ok=True)
        session = requests_cache.CachedSession(
            str(cache_dir / "pokeapi_http"),
            backend="sqlite",
            expire_after=cache_expire,
            allowable_codes=(200,),
        )
    retry = Retry(
        total=retries,
        backoff_factor=1.0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers["User-Agent"] = USER_AGENT
    return session


def default_session() -> requests.Session:
    """Session configured from the environment (``POKEAPI_CACHE_DIR``)."""
    cache_dir = os.getenv("POKEAPI_CACHE_DIR", ".cache")
    if cache_dir.lower() in {"", "off", "none"}:
        return build_session(None)
    return build_session(cache_dir)


def slim_pokemon(item: dict[str, Any]) -> dict[str, Any]:
    """Drop bulky, unused sections of a /pokemon/{id} payload.

    Sprites alone would add ~100 sparse columns. We keep the official artwork
    URL because it is the only image the notebook uses.
    """
    artwork = (
        ((item.get("sprites") or {}).get("other") or {})
        .get("official-artwork", {})
        .get("front_default")
    )
    slim = {k: v for k, v in item.items() if k not in POKEMON_DROP_KEYS}
    slim["artwork_url"] = artwork
    return slim


def slim_type(item: dict[str, Any]) -> dict[str, Any]:
    """Keep only what the type chart needs from /type/{name}.

    The full payload lists every Pokemon and move of the type, which would
    duplicate the pokemon tables.
    """
    return {
        "id": item["id"],
        "name": item["name"],
        "damage_relations": item.get("damage_relations", {}),
    }


def _prune(node: Any) -> Any:
    """Recursively drop null, empty-string and false values."""
    if isinstance(node, dict):
        pruned = {k: _prune(v) for k, v in node.items()}
        return {k: v for k, v in pruned.items() if v not in (None, "", False)}
    if isinstance(node, list):
        return [_prune(v) for v in node]
    return node


def slim_evolution_chain(item: dict[str, Any]) -> dict[str, Any]:
    """Prune empty fields of the nested `evolution_details` objects.

    Each detail has ~20 trigger conditions (item, gender, location, ...) and
    most are null. Without pruning dlt would try to infer a column for every
    one of them and warn about the all-null ones. The chain structure itself
    is left untouched; it is flattened with SQL (see `lakehouse.py`).
    """

    def walk(link: dict[str, Any]) -> dict[str, Any]:
        link = dict(link)
        link["evolution_details"] = _prune(link.get("evolution_details", []))
        link["evolves_to"] = [walk(child) for child in link.get("evolves_to", [])]
        return link

    return {**item, "chain": walk(item["chain"])}


def _entries(
    client: RESTClient, path: str, limit: int | None
) -> Iterator[dict[str, Any]]:
    """Yield `{name, url}` entries of a paginated PokeAPI list, up to `limit`."""
    page_size = min(PAGE_SIZE, limit) if limit else PAGE_SIZE
    pages = client.paginate(path, params={"limit": page_size})
    entries = (entry for page in pages for entry in page)
    yield from islice(entries, limit)


@dlt.source(name="pokeapi")
def pokeapi_source(
    pokemon_limit: int | None = None,
    evolution_limit: int | None = None,
    base_url: str = BASE_URL,
    session: requests.Session | None = None,
):
    """PokeAPI source.

    Args:
        pokemon_limit: Fetch only the first N Pokemon (``None`` = all).
        evolution_limit: Fetch only the first N evolution chains (``None`` = all).
        base_url: API root; overridden in tests to point at a local fake.
        session: HTTP session; defaults to a cached, retrying session.
    """
    client = RESTClient(
        base_url=base_url,
        session=session or default_session(),
        paginator=JSONLinkPaginator(next_url_path="next"),
        data_selector="results",
    )

    def detail(entry: dict[str, Any]) -> dict[str, Any]:
        response = client.get(entry["url"])
        response.raise_for_status()
        return response.json()

    @dlt.resource(selected=False)
    def pokemon_index() -> Iterator[dict[str, Any]]:
        yield from _entries(client, "pokemon", pokemon_limit)

    @dlt.resource(selected=False)
    def evolution_chain_index() -> Iterator[dict[str, Any]]:
        yield from _entries(client, "evolution-chain", evolution_limit)

    @dlt.resource(selected=False)
    def type_index() -> Iterator[dict[str, Any]]:
        yield from _entries(client, "type", None)

    # `replace` keeps reruns idempotent on plain Parquet files: each load swaps
    # the previous files of the table. The primary key documents the grain and
    # is checked by the tests. `merge` on this destination needs Delta/Iceberg.
    @dlt.transformer(
        data_from=pokemon_index,
        name="pokemon",
        primary_key="id",
        write_disposition="replace",
    )
    @dlt.defer
    def pokemon(entry: dict[str, Any]) -> dict[str, Any]:
        return detail(entry)

    @dlt.transformer(
        data_from=evolution_chain_index,
        name="evolution_chain",
        primary_key="id",
        write_disposition="replace",
    )
    @dlt.defer
    def evolution_chain(entry: dict[str, Any]) -> dict[str, Any]:
        return detail(entry)

    @dlt.transformer(
        data_from=type_index,
        name="pokemon_type",
        primary_key="id",
        write_disposition="replace",
    )
    @dlt.defer
    def pokemon_type(entry: dict[str, Any]) -> dict[str, Any]:
        return detail(entry)

    pokemon.add_map(slim_pokemon)
    evolution_chain.add_map(slim_evolution_chain)
    pokemon_type.add_map(slim_type)

    return pokemon, evolution_chain, pokemon_type
