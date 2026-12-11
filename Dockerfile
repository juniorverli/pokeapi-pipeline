# Ingestion image: PokeAPI -> Parquet (dlt). The query layer and notebook run on the host.
FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.13.14 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1 \
    POKEAPI_CACHE_DIR=/cache

RUN useradd --create-home app && mkdir /cache && chown app /cache
WORKDIR /app

# Dependencies first, so source changes do not invalidate this layer.
COPY pyproject.toml uv.lock .python-version README.md LICENSE ./
RUN uv sync --locked --no-dev --no-install-project

COPY src ./src
COPY .dlt/config.toml ./.dlt/config.toml
RUN uv sync --locked --no-dev

USER app
VOLUME /cache
ENTRYPOINT ["uv", "run", "--no-sync", "pokeapi-ingest"]
