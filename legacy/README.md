# Legacy: the 2022 notebook

`Coletando dados da API do site do Pokémon com PySpark.ipynb` is the original
version of this project, written in Portuguese in 2022 as a Databricks notebook.
It is kept unchanged for reference. The current pipeline is in the repository
root.

## What it did

1. Called the PokéAPI (`/pokemon`, `/evolution-chain`) with `requests` in a loop.
2. Saved every raw JSON response to DBFS with `dbutils.fs.put`.
3. Read the JSON back with PySpark and used `explode` to build five tables:
   `pokemon`, `types`, `moves`, `stats` and `evolution`.
4. Converted them with `toPandas()` and answered a set of questions in pandas.

The part worth keeping is the narrative: what Pokémon is, what the API
returns, the relational model, and the questions. The rewrite keeps all of it.

## Why it was rewritten

- **Nothing persisted except raw JSON.** The five tables only existed in
  memory. Every session started again from the raw files.
- **Databricks only.** `dbutils` and DBFS tie the notebook to one platform, and
  it cannot run on a laptop or in CI.
- **No retries, no incremental logic.** A single failed request stopped the
  loop, and a rerun fetched everything again.
- **Spark for a small dataset, then `toPandas()`.** About 1,300 Pokémon fit in
  memory easily. Spark added a cluster and the `toPandas()` call collapsed the
  result to one machine anyway.
- **Hard-coded answers.** The type-advantage question compared only fire/fighting
  against bug/flying instead of using the type chart.
