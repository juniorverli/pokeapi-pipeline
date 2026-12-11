"""Unit tests for the dlt source with mocked HTTP (no server, no destination)."""

from __future__ import annotations

import pytest
import responses

from pokeapi_lakehouse.ingest import parse_limit
from pokeapi_lakehouse.lakehouse import evolution_pairs_sql
from pokeapi_lakehouse.source import (
    BASE_URL,
    build_session,
    pokeapi_source,
    slim_evolution_chain,
    slim_pokemon,
    slim_type,
)


def _list_page(path: str, ids: list[int], next_offset: int | None, limit: int) -> dict:
    return {
        "count": 5,
        "next": f"{BASE_URL}/{path}?offset={next_offset}&limit={limit}" if next_offset else None,
        "previous": None,
        "results": [{"name": f"p{i}", "url": f"{BASE_URL}/{path}/{i}/"} for i in ids],
    }


def test_slim_pokemon_drops_bulky_sections_and_keeps_artwork():
    raw = {
        "id": 1,
        "name": "bulbasaur",
        "moves": [{"move": {"name": "tackle"}}],
        "sprites": {"front_default": "x", "other": {"official-artwork": {"front_default": "art.png"}}},
        "game_indices": [1, 2],
        "held_items": [],
        "past_types": [],
    }
    slim = slim_pokemon(raw)
    assert slim["artwork_url"] == "art.png"
    assert slim["moves"] == raw["moves"]
    for key in ("sprites", "game_indices", "held_items", "past_types"):
        assert key not in slim


def test_slim_pokemon_without_artwork():
    assert slim_pokemon({"id": 1, "sprites": {"other": None}})["artwork_url"] is None


def test_slim_type_keeps_only_damage_relations():
    raw = {"id": 10, "name": "fire", "pokemon": [1, 2], "moves": [3], "damage_relations": {"x": []}}
    assert slim_type(raw) == {"id": 10, "name": "fire", "damage_relations": {"x": []}}


def test_slim_evolution_chain_prunes_empty_details_at_every_depth():
    detail = {"item": None, "gender": None, "min_level": 16, "time_of_day": "", "trigger": {"name": "level-up"}, "needs_rain": False}
    raw = {
        "id": 1,
        "chain": {
            "species": {"name": "a"},
            "evolution_details": [],
            "evolves_to": [
                {
                    "species": {"name": "b"},
                    "evolution_details": [detail],
                    "evolves_to": [
                        {"species": {"name": "c"}, "evolution_details": [detail], "evolves_to": []}
                    ],
                }
            ],
        },
    }
    slim = slim_evolution_chain(raw)
    stage1 = slim["chain"]["evolves_to"][0]
    stage2 = stage1["evolves_to"][0]
    assert stage1["evolution_details"] == [{"min_level": 16, "trigger": {"name": "level-up"}}]
    assert stage2["evolution_details"] == stage1["evolution_details"]
    assert stage2["species"] == {"name": "c"}


@pytest.mark.parametrize(
    ("value", "expected"),
    [(None, None), ("", None), ("0", None), ("all", None), (20, 20), ("20", 20)],
)
def test_parse_limit(value, expected):
    assert parse_limit(value) == expected


def test_parse_limit_rejects_negative():
    with pytest.raises(ValueError):
        parse_limit("-1")


def _detail(i: int) -> dict:
    return {"id": i, "name": f"p{i}", "sprites": {}, "moves": []}


@responses.activate
def test_pokemon_resource_follows_next_links():
    responses.get(f"{BASE_URL}/pokemon", json=_list_page("pokemon", [1, 2], 2, 100), match=[responses.matchers.query_param_matcher({"limit": "100"})])
    responses.get(f"{BASE_URL}/pokemon", json=_list_page("pokemon", [3], None, 100), match=[responses.matchers.query_param_matcher({"offset": "2", "limit": "100"})])
    for i in (1, 2, 3):
        responses.get(f"{BASE_URL}/pokemon/{i}/", json=_detail(i))

    rows = list(pokeapi_source(session=build_session(None)).resources["pokemon"])

    assert sorted(row["id"] for row in rows) == [1, 2, 3]
    assert all("sprites" not in row and "artwork_url" in row for row in rows)


@responses.activate
def test_pokemon_limit_stops_pagination_and_detail_calls():
    # The list advertises more pages, but a limit of 2 must not request them.
    responses.get(f"{BASE_URL}/pokemon", json=_list_page("pokemon", [1, 2], 2, 2), match=[responses.matchers.query_param_matcher({"limit": "2"})])
    for i in (1, 2):
        responses.get(f"{BASE_URL}/pokemon/{i}/", json=_detail(i))

    rows = list(pokeapi_source(pokemon_limit=2, session=build_session(None)).resources["pokemon"])

    assert sorted(row["id"] for row in rows) == [1, 2]
    called = [call.request.url for call in responses.calls]
    assert len(called) == 3, called  # one list page + two details


@responses.activate
def test_evolution_chain_resource_fetches_details():
    responses.get(f"{BASE_URL}/evolution-chain", json={"count": 1, "next": None, "previous": None, "results": [{"url": f"{BASE_URL}/evolution-chain/1/"}]})
    responses.get(
        f"{BASE_URL}/evolution-chain/1/",
        json={"id": 1, "chain": {"species": {"name": "a"}, "evolution_details": [], "evolves_to": []}},
    )
    rows = list(pokeapi_source(session=build_session(None)).resources["evolution_chain"])
    assert [row["id"] for row in rows] == [1]


@responses.activate
def test_http_error_is_raised_not_swallowed():
    responses.get(f"{BASE_URL}/pokemon", json=_list_page("pokemon", [1], None, 100))
    responses.get(f"{BASE_URL}/pokemon/1/", status=404)
    with pytest.raises(Exception, match="404|Not Found|failed"):
        list(pokeapi_source(session=build_session(None)).resources["pokemon"])


@responses.activate
def test_cached_session_serves_repeat_requests_from_disk(tmp_path):
    responses.get(f"{BASE_URL}/pokemon/1/", json={"id": 1})
    session = build_session(tmp_path)
    for _ in range(3):
        assert session.get(f"{BASE_URL}/pokemon/1/").json() == {"id": 1}
    assert len(responses.calls) == 1


def test_evolution_pairs_sql_adapts_to_available_depths():
    base = "evolution_chain__chain__evolves_to"
    assert "WHERE false" in evolution_pairs_sql({"pokemon"})
    one = evolution_pairs_sql({base})
    assert "UNION ALL" not in one
    two = evolution_pairs_sql({base, f"{base}__evolves_to"})
    assert two.count("UNION ALL") == 1
    assert "e2._dlt_parent_id = e1._dlt_id" in two
    three = evolution_pairs_sql({base, f"{base}__evolves_to", f"{base}__evolves_to__evolves_to"})
    assert three.count("UNION ALL") == 2
