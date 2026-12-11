"""End-to-end: fake PokeAPI -> dlt -> Parquet -> DuckDB views and SQL.

Each test runs the real pipeline against a local filesystem destination and
against an S3-compatible bucket (MinIO in CI, moto locally), then queries the
result through the same DuckDB module the notebook uses.
"""

from __future__ import annotations

import dlt
import pytest

from pokeapi_lakehouse.ingest import run
from pokeapi_lakehouse.lakehouse import LakehouseConfig, LakehouseError, connect, list_tables
from pokeapi_lakehouse.source import build_session

CHILD_TABLES = {
    "pokemon__moves",
    "pokemon__moves__version_group_details",
    "pokemon__stats",
    "pokemon__types",
    "pokemon__abilities",
}


@pytest.fixture(params=["local", "s3"])
def lake(request, tmp_path, fake_api):
    """Returns `ingest(**limits)` and the `LakehouseConfig` it writes to."""
    pipelines_dir = str(tmp_path / "pipelines")
    if request.param == "local":
        bucket = tmp_path / "bucket"
        destination = dlt.destinations.filesystem(bucket_url=str(bucket))
        config = LakehouseConfig.from_path(str(bucket / "pokeapi"))
    else:
        bucket_url, credentials, make_config = request.getfixturevalue("s3_bucket")
        destination = dlt.destinations.filesystem(bucket_url=bucket_url, credentials=credentials)
        config = make_config()

    def ingest(pokemon_limit=None, evolution_limit=None):
        return run(
            pokemon_limit=pokemon_limit,
            evolution_limit=evolution_limit,
            destination=destination,
            base_url=fake_api.base_url,
            session=build_session(None),
            pipelines_dir=pipelines_dir,
        )

    return ingest, config


def test_subset_run_writes_parquet_tables(lake, fake_api):
    ingest, config = lake
    ingest(pokemon_limit=5, evolution_limit=2)

    con = connect(config)
    tables = set(list_tables(con, config))
    assert {"pokemon", "evolution_chain", "pokemon_type"} <= tables
    assert CHILD_TABLES <= tables

    assert con.execute("SELECT count(*) FROM pokemon").fetchone() == (5,)
    assert con.execute("SELECT count(*) FROM raw.evolution_chain").fetchone() == (2,)
    # The limit applies to the API calls too, not only to what is written.
    detail_calls = [p for p in fake_api.hits if p.startswith("/api/v2/pokemon/")]
    assert len(detail_calls) == 5


def test_model_views_expose_the_2022_relational_model(lake):
    ingest, config = lake
    ingest()
    con = connect(config)

    name, height, is_default = con.execute(
        "SELECT name, height, is_default FROM pokemon WHERE id = 1"
    ).fetchone()
    assert (name, is_default) == ("bulbasaur", True)
    assert height > 0

    assert con.execute("SELECT first_type, second_type FROM types WHERE id = 1").fetchone() == ("grass", "poison")
    assert con.execute("SELECT second_type FROM types WHERE id = 133").fetchone() == (None,)

    stat_names = {r[0] for r in con.execute("SELECT DISTINCT stat_name FROM stats").fetchall()}
    assert stat_names == {"hp", "attack", "defense", "special-attack", "special-defense", "speed"}
    assert con.execute("SELECT count(*) FROM stats WHERE id = 1").fetchone() == (6,)

    moves = con.execute(
        "SELECT move_name, move_learn_method_name, version_group_name FROM moves WHERE id = 1"
    ).fetchall()
    assert moves and all(len(row) == 3 for row in moves)


def test_primary_keys_are_unique(lake):
    ingest, config = lake
    ingest()
    con = connect(config)
    for table in ("pokemon", "evolution_chain", "pokemon_type"):
        total, distinct = con.execute(f"SELECT count(*), count(DISTINCT id) FROM raw.{table}").fetchone()
        assert total == distinct > 0, table
    # Child rows always point at an existing parent.
    orphans = con.execute(
        "SELECT count(*) FROM raw.pokemon__stats s "
        "LEFT JOIN raw.pokemon p ON p._dlt_id = s._dlt_parent_id WHERE p.id IS NULL"
    ).fetchone()
    assert orphans == (0,)


def test_rerun_does_not_duplicate_rows(lake):
    ingest, config = lake
    ingest()
    first = connect(config)
    before = {
        t: first.execute(f"SELECT count(*) FROM raw.{t}").fetchone()[0]
        for t in ("pokemon", "pokemon__moves", "pokemon__stats", "evolution_chain")
    }
    ingest()
    second = connect(config)
    after = {t: second.execute(f"SELECT count(*) FROM raw.{t}").fetchone()[0] for t in before}
    assert after == before


def test_evolution_sql_flattens_chains_into_pairs(lake):
    ingest, config = lake
    ingest()
    con = connect(config)

    pairs = set(con.execute("SELECT pokemon, evolves_to FROM evolution_pairs").fetchall())
    # Three stages become two pairs.
    assert {("bulbasaur", "ivysaur"), ("ivysaur", "venusaur")} <= pairs
    # Pikachu's chain starts at a baby form.
    assert {("pichu", "pikachu"), ("pikachu", "raichu")} <= pairs
    # Branching: Eevee has several evolutions.
    eevee = {evolves_to for pokemon, evolves_to in pairs if pokemon == "eevee"}
    assert {"vaporeon", "jolteon", "flareon"} <= eevee
    assert not any(a == b for a, b in pairs)

    # `evolution` keeps only pairs whose both sides are in the dataset (14 fixture Pokemon).
    rows = con.execute("SELECT id, name, evolves_to_id, evol FROM evolution").fetchall()
    assert (133, "eevee", 134, "vaporeon") in rows
    assert (2, "ivysaur", 3, "venusaur") in rows
    assert all(evol != "espeon" for *_, evol in rows)

    branching = con.execute(
        "SELECT pokemon FROM evolution_pairs GROUP BY pokemon HAVING count(DISTINCT evolves_to) > 1"
    ).fetchall()
    assert ("eevee",) in branching


def test_type_chart_view(lake):
    ingest, config = lake
    ingest()
    con = connect(config)
    advantages = set(con.execute("SELECT attacker_type, defender_type FROM type_advantage").fetchall())
    assert ("fire", "grass") in advantages
    assert ("water", "fire") in advantages
    assert ("fire", "water") not in advantages


def test_transient_server_error_is_retried(lake, fake_api):
    ingest, config = lake
    fake_api.fail_once.add("/api/v2/pokemon/1/")
    ingest(pokemon_limit=3, evolution_limit=1)
    assert fake_api.hits["/api/v2/pokemon/1/"] == 2  # one 503, one success
    assert connect(config).execute("SELECT count(*) FROM pokemon").fetchone() == (3,)


def test_missing_dataset_gives_a_clear_error(tmp_path):
    with pytest.raises(LakehouseError, match="Run the ingestion"):
        connect(LakehouseConfig.from_path(str(tmp_path / "empty")))
