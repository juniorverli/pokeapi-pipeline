"""Query layer: DuckDB over the Parquet files that dlt wrote.

``connect()`` returns a DuckDB connection with two layers of views:

``raw.*``
    One view per dlt table (``raw.pokemon``, ``raw.pokemon__moves``, ...),
    exactly as normalised by dlt.
``main.*``
    The relational model used by the notebook: ``pokemon``, ``types``,
    ``moves``, ``stats``, ``evolution`` and ``type_advantage``. These are plain
    SQL over ``raw.*``; see ``MODEL_SQL`` and ``evolution_pairs_sql``.

The same code reads from S3-compatible storage (RustFS in the compose setup,
through DuckDB's ``httpfs``) or from a local directory, which the tests use.
"""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import urlparse

import duckdb

DEFAULT_DATASET = "pokeapi"
EVOLUTION_TABLE = "evolution_chain"
EVOLUTION_NODE = "evolution_chain__chain"


class QueryError(RuntimeError):
    """Raised when the Parquet dataset is missing or incomplete."""


def _lit(value: str) -> str:
    """SQL string literal."""
    return "'" + value.replace("'", "''") + "'"


@dataclass(frozen=True)
class DatasetConfig:
    """Where the Parquet dataset lives.

    ``root`` is the dataset folder, e.g. ``s3://pokeapi-pipeline/pokeapi`` or
    ``/data/pokeapi``. S3 settings are only used for ``s3://`` roots.
    """

    root: str
    endpoint_url: str | None = None
    access_key_id: str | None = None
    secret_access_key: str | None = None
    region: str = "us-east-1"

    @property
    def is_s3(self) -> bool:
        return self.root.startswith(("s3://", "s3a://"))

    @classmethod
    def from_path(cls, path: str) -> DatasetConfig:
        return cls(root=str(path).removeprefix("file://").rstrip("/"))

    @classmethod
    def from_dlt(cls, dataset_name: str = DEFAULT_DATASET) -> DatasetConfig:
        """Reuse the ingestion settings (``.dlt/*.toml`` or environment).

        One configuration for both sides: whatever dlt writes to is what
        DuckDB reads from.
        """
        import dlt

        bucket_url = dlt.config["destination.filesystem.bucket_url"].rstrip("/")
        root = f"{bucket_url}/{dataset_name}"
        if not root.startswith(("s3://", "s3a://")):
            return cls.from_path(root)

        def secret(key: str) -> str | None:
            return dlt.secrets.get(f"destination.filesystem.credentials.{key}")

        return cls(
            root=root.replace("s3a://", "s3://"),
            endpoint_url=secret("endpoint_url"),
            access_key_id=secret("aws_access_key_id"),
            secret_access_key=secret("aws_secret_access_key"),
            region=secret("region_name") or "us-east-1",
        )


def _configure_s3(con: duckdb.DuckDBPyConnection, cfg: DatasetConfig) -> None:
    con.execute("INSTALL httpfs")
    con.execute("LOAD httpfs")
    options = [
        "TYPE S3",
        f"KEY_ID {_lit(cfg.access_key_id or '')}",
        f"SECRET {_lit(cfg.secret_access_key or '')}",
        f"REGION {_lit(cfg.region)}",
    ]
    if cfg.endpoint_url:
        url = urlparse(cfg.endpoint_url)
        options += [
            f"ENDPOINT {_lit(url.netloc)}",
            "URL_STYLE 'path'",  # S3-compatible servers serve /bucket/key, not bucket.host
            f"USE_SSL {'true' if url.scheme == 'https' else 'false'}",
        ]
    con.execute(f"CREATE OR REPLACE SECRET pokeapi_s3 ({', '.join(options)})")


def list_tables(con: duckdb.DuckDBPyConnection, cfg: DatasetConfig) -> list[str]:
    """Names of the dlt tables that have Parquet files under ``cfg.root``."""
    files = con.execute(f"SELECT file FROM glob({_lit(cfg.root + '/*/*.parquet')})").fetchall()
    return sorted({row[0].rsplit("/", 2)[-2] for row in files})


def evolution_pairs_sql(tables: set[str] | list[str]) -> str:
    """SQL that flattens evolution chains into ``(chain_id, pokemon, evolves_to)``.

    dlt normalises the recursive ``chain.evolves_to`` structure into one child
    table per depth: ``evolution_chain__chain__evolves_to`` (stage 1),
    ``..__evolves_to__evolves_to`` (stage 2), and so on. Each depth is joined
    to its parent through ``_dlt_parent_id = _dlt_id`` and the results are
    stacked. Depths that do not exist in the data are skipped, so the query
    adapts to whatever dlt produced.
    """
    tables = set(tables)
    branches: list[str] = []
    depth = 1
    while f"{EVOLUTION_NODE}{'__evolves_to' * depth}" in tables:
        joins = [f"FROM raw.{EVOLUTION_TABLE} AS c"]
        parent_alias, parent_species = "c", "c.chain__species__name"
        for level in range(1, depth + 1):
            alias = f"e{level}"
            table = f"{EVOLUTION_NODE}{'__evolves_to' * level}"
            joins.append(
                f"JOIN raw.{table} AS {alias} ON {alias}._dlt_parent_id = {parent_alias}._dlt_id"
            )
            if level < depth:
                parent_alias, parent_species = alias, f"{alias}.species__name"
        branches.append(
            f"SELECT c.id AS chain_id, {parent_species} AS pokemon, "
            f"e{depth}.species__name AS evolves_to\n  " + "\n  ".join(joins)
        )
        depth += 1
    if not branches:
        return (
            "SELECT NULL::BIGINT AS chain_id, NULL::VARCHAR AS pokemon, "
            "NULL::VARCHAR AS evolves_to WHERE false"
        )
    return "\nUNION ALL\n".join(branches)


# The relational model. Names follow the 2022 notebook (pokemon, types, moves,
# stats, evolution) plus `type_advantage`, which replaces its hard-coded
# fire/fighting vs bug/flying comparison with the real type chart.
MODEL_SQL: dict[str, str] = {
    "pokemon": """
        SELECT id, name, species__name AS species, base_experience, height,
               weight, is_default, artwork_url
        FROM raw.pokemon
    """,
    "types": """
        SELECT p.id,
               max(t.type__name) FILTER (t.slot = 1) AS first_type,
               max(t.type__name) FILTER (t.slot = 2) AS second_type
        FROM raw.pokemon AS p
        JOIN raw.pokemon__types AS t ON t._dlt_parent_id = p._dlt_id
        GROUP BY p.id
    """,
    "moves": """
        SELECT p.id, m.move__name AS move_name,
               d.move_learn_method__name AS move_learn_method_name,
               d.version_group__name AS version_group_name,
               d.level_learned_at
        FROM raw.pokemon AS p
        JOIN raw.pokemon__moves AS m ON m._dlt_parent_id = p._dlt_id
        JOIN raw.pokemon__moves__version_group_details AS d ON d._dlt_parent_id = m._dlt_id
    """,
    "stats": """
        SELECT p.id, s.stat__name AS stat_name, s.base_stat
        FROM raw.pokemon AS p
        JOIN raw.pokemon__stats AS s ON s._dlt_parent_id = p._dlt_id
    """,
    "type_advantage": """
        SELECT t.name AS attacker_type, d.name AS defender_type
        FROM raw.pokemon_type AS t
        JOIN raw.pokemon_type__damage_relations__double_damage_to AS d
          ON d._dlt_parent_id = t._dlt_id
    """,
}

# Evolution pairs carry the Pokemon id of both sides. Chains refer to species
# names, so we join to the default form of each species: "wormadam" is the
# species, "wormadam-plant" is its default Pokemon.
EVOLUTION_SQL = """
    SELECT a.id AS id, pairs.pokemon AS name, b.id AS evolves_to_id,
           pairs.evolves_to AS evol, pairs.chain_id
    FROM evolution_pairs AS pairs
    JOIN pokemon AS a ON a.species = pairs.pokemon AND a.is_default
    JOIN pokemon AS b ON b.species = pairs.evolves_to AND b.is_default
"""


def create_views(con: duckdb.DuckDBPyConnection, cfg: DatasetConfig) -> list[str]:
    """Create ``raw.*`` and model views. Returns the dlt table names found."""
    tables = list_tables(con, cfg)
    if "pokemon" not in tables:
        raise QueryError(
            f"No Parquet tables found under {cfg.root}. Run the ingestion first "
            "(`uv run pokeapi-ingest`)."
        )
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    for table in tables:
        con.execute(
            f'CREATE OR REPLACE VIEW raw."{table}" AS '
            f"SELECT * FROM read_parquet({_lit(f'{cfg.root}/{table}/*.parquet')}, union_by_name = true)"
        )
    for name, sql in MODEL_SQL.items():
        con.execute(f"CREATE OR REPLACE VIEW {name} AS {sql}")
    con.execute(f"CREATE OR REPLACE VIEW evolution_pairs AS {evolution_pairs_sql(tables)}")
    con.execute(f"CREATE OR REPLACE VIEW evolution AS {EVOLUTION_SQL}")
    return tables


def connect(config: DatasetConfig | None = None) -> duckdb.DuckDBPyConnection:
    """Open an in-memory DuckDB connection with the model views."""
    cfg = config or DatasetConfig.from_dlt()
    con = duckdb.connect()
    if cfg.is_s3:
        _configure_s3(con, cfg)
    create_views(con, cfg)
    return con
