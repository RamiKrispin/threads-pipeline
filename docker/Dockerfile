# One image for the three containers of Dagster. `threads-pipeline dagster on` builds it.
FROM ghcr.io/astral-sh/uv:0.12.13-python3.13-trixie-slim AS build
# The SDK comes from GitHub at a fixed commit, which needs git.
RUN apt-get update && apt-get install --yes --no-install-recommends git ca-certificates
WORKDIR /build
ENV UV_PROJECT_ENVIRONMENT=/app UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1 UV_PYTHON_DOWNLOADS=never
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --locked --no-dev --group dagster --no-install-project
COPY src src
RUN uv sync --locked --no-dev --group dagster --no-editable
COPY COMMIT /app/COMMIT
# install.sh makes the files readable only by you, and COPY gives them to root like that.
RUN chmod -R a+rX /app

FROM postgres:18.7-trixie AS database

FROM python:3.13-slim-trixie
# The programs for backups, in the version of the database and from the same source.
COPY --from=database /usr/local/share/keyrings/postgres.gpg.asc /usr/local/share/keyrings/
COPY --from=database /etc/apt/sources.list.d/pgdg.list /etc/apt/sources.list.d/
RUN apt-get update && apt-get install --yes --no-install-recommends postgresql-client-18 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /app /app
COPY docker/dagster.yaml docker/workspace.yaml /dagster/
# The containers run as you, so that new files in the private folder are yours.
RUN chmod a+r /dagster/* && chmod 1777 /dagster
ENV PATH=/app/bin:$PATH DAGSTER_HOME=/dagster HOME=/tmp PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "threads_pipeline.container"]
