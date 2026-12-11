# pokeapi-pipeline

A small data pipeline for the PokéAPI: dlt extracts and normalises the API into Parquet on RustFS (S3-compatible object storage), and DuckDB queries it from a notebook.

## Why

In 2022 I built this analysis as a single Databricks notebook: `requests` in a loop, raw JSON saved to DBFS, PySpark `explode` to build five tables, then `toPandas()` to answer questions. It worked once, but nothing persisted except the raw JSON, it only ran on Databricks, and it had no retries or incremental logic. The original is kept unchanged in [`legacy/`](legacy/README.md).

This repository rebuilds the same project with the tools I would use today, and keeps the part of the notebook worth keeping: the narrative, the relational model and the questions.

## Architecture

```mermaid
flowchart LR
    api["PokéAPI<br/>/pokemon, /evolution-chain, /type"]
    subgraph ingest["Ingestion (Docker, uv)"]
        dlt["dlt<br/>extract + normalise"]
    end
    subgraph storage["RustFS (S3)"]
        parquet[("Parquet<br/>one folder per table")]
    end
    subgraph query["Query layer (Python)"]
        duck["DuckDB + httpfs<br/>views + SQL"]
    end
    nb["Notebook<br/>presentation layer"]

    api -->|"REST, cached, retries"| dlt
    dlt -->|"Parquet"| parquet
    parquet --> duck
    duck --> nb
```

- **Extraction.** dlt's REST client reads each paginated list, and a `@dlt.transformer` fetches the detail document of every item. Requests go through a cached session with retries, and detail calls run in a pool of four threads.
- **Normalisation.** dlt unnests the JSON into tables: `pokemon`, `pokemon__moves`, `pokemon__moves__version_group_details`, `pokemon__stats`, `pokemon__types`, and so on.
- **Storage.** The dlt filesystem destination writes Parquet to a RustFS bucket, one folder per table.
- **Query.** [`query.py`](src/pokeapi_pipeline/query.py) opens DuckDB with `httpfs` configured for a path-style S3 endpoint and creates views: `raw.*` for the dlt tables, and a relational model on top (`pokemon`, `types`, `moves`, `stats`, `evolution`, `type_advantage`).
- **Presentation.** [`notebooks/pokemon_analysis.ipynb`](notebooks/pokemon_analysis.ipynb) tells the story and answers the questions in SQL.

## Quickstart

You need [uv](https://docs.astral.sh/uv/) and Docker with Compose.

```bash
# 1. Local credentials for the notebook (the defaults match docker-compose.yml)
cp .dlt/secrets.toml.example .dlt/secrets.toml

# 2. Start RustFS and create the bucket
docker compose up -d

# 3. Run the ingestion in a container
docker compose run --rm ingest                      # everything: ~1,350 Pokémon, ~540 chains
POKEAPI_LIMIT=20 docker compose run --rm ingest     # or a small subset

# 4. Open the notebook
uv sync
uv run jupyter lab notebooks/pokemon_analysis.ipynb
```

A full run makes about 1,900 requests and took about four and a half minutes on a cold cache. The responses are cached in a Docker volume, so a rerun is much faster and does not call the API again. The RustFS console is at http://localhost:9001.

Without Docker, the ingestion also runs on the host, with a local folder as the destination:

```bash
export DESTINATION__FILESYSTEM__BUCKET_URL=/absolute/path/to/data
uv run pokeapi-ingest --limit 20
```

The notebook reads from the same location, because both sides use the same dlt configuration (`.dlt/config.toml`, `.dlt/secrets.toml` or `DESTINATION__FILESYSTEM__*` environment variables). If port 9000 is already in use, set `RUSTFS_API_PORT` and `RUSTFS_CONSOLE_PORT` for compose and change `endpoint_url` in `.dlt/secrets.toml` to match.

## Results

Answers from the full run committed in the notebook (11 December 2026: 1,351 Pokémon, of which 1,025 are default forms; 540 evolution chains). The API changes as new games come out, so a later run can differ.

| # | Question | Answer |
|---|---|---|
| 1 | Tallest Pokémon, all forms | `eternatus-eternamax`, 100 m |
| 2 | Pokémon with more than one evolution path | 19, led by Eevee with 8 |
| 3 | Pure ice type that gives the most experience (default forms) | Glastrier, 290 |
| 4 | Move learned by most Pokémon by level-up, and the strongest attacker among them | Tackle in Scarlet/Violet (246 Pokémon); Glastrier and Baxcalibur, attack 145 |
| 5 | Largest single-stat increase when evolving | Happiny to Chansey, hp +150; Nincada to Ninjask and Shelmet to Accelgor, speed +120 |
| 6 | Largest type advantage over other Pokémon (default forms) | Crabominable, Swinub, Piloswine and Mamoswine, each with an advantage over 622 of 1,025 |
| 7 | Tallest Pokémon, default forms | Eternatus, 20 m |
| 8 | Heaviest Pokémon, default forms | Cosmoem and Celesteela, 999.9 kg |

Question 5 lists the top seven values, with ties kept (nine rows in the notebook). The full dataset is about 17 MiB of Parquet, of which most is `pokemon__moves__version_group_details` (about 666,000 rows).

## Repository layout

```
.
├── src/pokeapi_pipeline/
│   ├── source.py          dlt source: resources, HTTP session, cleanup maps
│   ├── ingest.py          pipeline runner and CLI (pokeapi-ingest)
│   └── query.py       DuckDB views, evolution SQL, model definitions
├── notebooks/
│   └── pokemon_analysis.ipynb
├── tests/                 unit tests, integration tests, fake PokéAPI, fixtures
├── scripts/
│   └── build_test_fixtures.py   refreshes tests/fixtures from the live API
├── legacy/                the 2022 Databricks notebook, unchanged, with a README
├── .dlt/
│   ├── config.toml        non-secret dlt config
│   └── secrets.toml.example
├── Dockerfile             ingestion image (uv)
├── docker-compose.yml     RustFS, bucket creation, ingestion
└── .github/workflows/ci.yml
```

## Design decisions and limits

**dlt does both ingestion and normalisation.** The hard part of this data is that it is nested JSON. dlt already turns nested lists into child tables with parent keys, infers column types and writes Parquet, so there is no `explode` code to write and keep. The only hand-written flattening is the evolution SQL, because the evolution chain is recursive and dlt produces one table per depth.

**No dbt.** After dlt, the "transformations" are seven views, one of which stacks the evolution tables. That is about a hundred lines of SQL in one module, covered by tests. A dbt project would add a second tool, a profile and a build step for logic that fits on one screen. If the model grew to dozens of tables or needed documentation and lineage, dbt (with `dbt-duckdb`) would be the next step.

**No Spark.** The whole dataset is about 17 MiB of Parquet. DuckDB reads it from RustFS in well under a second per query on a laptop.

**Write disposition is `replace`, with a primary key.** The plain Parquet filesystem destination in dlt supports `append` and `replace` but not `merge` (that needs Delta or Iceberg tables). Each run replaces the files of every table, so reruns never duplicate rows, and the tests check that primary keys are unique and that counts do not change on a second run. The consequence is that every run is a full refresh, not incremental. The HTTP cache keeps that cheap: responses are cached for 30 days, so delete `.cache/` (or the `pokeapi-cache` volume) to force fresh data.

**One extra endpoint compared to 2022.** Question 6 asks which Pokémon have a type advantage over others. The 2022 notebook hard-coded one fire/fighting against bug/flying comparison. The pipeline now also extracts `/type` (21 small documents) so the answer uses the real type chart. Advantage here means at least one super-effective type, as the question defines it. Resistances and immunities are ignored.

**Cleanup is limited to three `add_map` functions.** They drop sprites, game indices and other bulky unused sections of `/pokemon/{id}` (keeping the official artwork URL), keep only damage relations from `/type/{id}`, and remove empty condition fields from evolution details.

**Evolution chains are joined by species.** Chains reference species names, but the default Pokémon of a species can have a different name (`wormadam` and `wormadam-plant`). The 2022 notebook joined on name and lost these.

**RustFS for object storage.** MinIO's community edition went into maintenance mode in December 2025 and stopped publishing images and binaries, so it can no longer be pinned reliably. RustFS is Apache-2.0, S3-compatible and used in Apache Polaris' official getting-started guides. Compose and CI pin the exact image `rustfs/rustfs:1.0.7`, never `latest`; bump both together. The same image provides the `rc` CLI that creates the bucket, so no second image is needed. The credentials in `docker-compose.yml` (`rustfslocal`) are local-only defaults for development; override them with a `.env` file, and do not expose the ports beyond localhost.

**Other limits.**
- The views are not materialised. DuckDB reads Parquet on every query, which is fine at this size.
- The notebook's "what the API returns" section calls the API directly, through the cached session. The rest only reads from object storage.
- The notebook was executed against RustFS 1.0.7 (Podman, not Docker, on the machine where it was built), and CI runs the tests against a RustFS container.

## Tests

```bash
uv sync --locked
uv run pytest
```

- **Unit tests** (`tests/test_source_unit.py`) cover the source with mocked HTTP: pagination, the limit, the cleanup functions, the response cache and the evolution SQL generator.
- **Integration tests** (`tests/test_integration.py`) run the real pipeline on a fake local PokéAPI built from trimmed real responses (`tests/fixtures/pokeapi.json`). Each test runs twice, once with a local folder and once with an S3 bucket. They check the Parquet tables, child tables, unique primary keys, idempotent reruns, retry after a 503, the model views, the evolution pairs and the type chart.
- **S3 backend.** In CI, the tests use a RustFS container. Locally, with nothing configured, they use [moto](https://github.com/getmoto/moto)'s S3 server, so no Docker is needed. To point them at your own RustFS (or any S3-compatible server), set `POKEAPI_TEST_S3_ENDPOINT`, `POKEAPI_TEST_S3_KEY` and `POKEAPI_TEST_S3_SECRET`.
- **Notebook check** (`tests/test_notebook.py`) verifies that the committed notebook has outputs, ran in order and has no errors.

CI (`.github/workflows/ci.yml`) runs `uv sync --locked` and `uv run pytest` against a RustFS service container, and builds the ingestion image.

## License

[MIT](LICENSE)
