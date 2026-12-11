"""Rebuild tests/fixtures/pokeapi.json from the live PokeAPI.

The fixture is a trimmed copy of real responses (a dozen Pokemon, their
evolution chains, all types) so the tests exercise the real payload shape
without touching the network. Run it only when the fixture needs refreshing:

    uv run python scripts/build_test_fixtures.py
"""

from __future__ import annotations

import json
from pathlib import Path

from pokeapi_lakehouse.source import BASE_URL, build_session

# Bulbasaur line, Pikachu line (with baby), Eevee and its branching evolutions,
# plus a few ice types for the notebook questions.
POKEMON_IDS = [1, 2, 3, 25, 26, 133, 134, 135, 136, 87, 124, 131, 144, 172]
MAX_MOVES = 8
MAX_LISTED = 2  # entries kept in the `pokemon` / `moves` lists of a type

OUT = Path(__file__).resolve().parents[1] / "tests" / "fixtures" / "pokeapi.json"


def main() -> None:
    session = build_session(".cache")

    def get(path: str) -> dict:
        response = session.get(f"{BASE_URL}/{path}", timeout=30)
        response.raise_for_status()
        return response.json()

    pokemon, chain_ids = [], []
    for pokemon_id in POKEMON_IDS:
        item = get(f"pokemon/{pokemon_id}")
        item["moves"] = item["moves"][:MAX_MOVES]
        item["sprites"].pop("versions", None)  # large and irrelevant to the tests
        pokemon.append(item)
        species = get(f"pokemon-species/{pokemon_id}")
        chain_id = int(species["evolution_chain"]["url"].rstrip("/").rsplit("/", 1)[1])
        if chain_id not in chain_ids:
            chain_ids.append(chain_id)

    chains = [get(f"evolution-chain/{chain_id}") for chain_id in sorted(chain_ids)]

    types = []
    for entry in get("type?limit=100")["results"]:
        item = get(entry["url"].removeprefix(BASE_URL + "/"))
        item["pokemon"] = item["pokemon"][:MAX_LISTED]
        item["moves"] = item["moves"][:MAX_LISTED]
        types.append(item)

    OUT.write_text(
        json.dumps({"pokemon": pokemon, "evolution_chain": chains, "type": types}, separators=(",", ":"))
    )
    print(f"{OUT} ({OUT.stat().st_size / 1024:.0f} KiB): {len(pokemon)} pokemon, "
          f"{len(chains)} chains, {len(types)} types")


if __name__ == "__main__":
    main()
