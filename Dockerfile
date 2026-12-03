FROM python:3.11-trixie AS base

COPY --from=ghcr.io/astral-sh/uv:0.11.16 /uv /uvx /bin/

ENV UV_NO_DEV=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    MPLCONFIGDIR=/tmp/matplotlib \
    XDG_CACHE_HOME=/tmp/cache

RUN apt-get update && apt-get install -yq --no-upgrade unzip curl && rm -rf /var/lib/apt/lists/*

RUN groupadd --gid 10001 worker && useradd --create-home --uid 10001 --gid 10001 worker && mkdir /app /work && chown worker:worker /app /work
WORKDIR /app

CMD ["/app/.venv/bin/python", "-m", "crucible_worker"]


FROM base AS ingestion

ENV WORKER_KIND=ingestion
COPY rabbitmq/50-crucible-worker-ingestion.json /usr/share/crucible/rabbitmq/
USER 10001:10001

COPY --chown=worker:worker pyproject.toml uv.lock .python-version ./
RUN uv sync --locked --extra ingestion --no-install-project

COPY --chown=worker:worker . .
RUN uv sync --locked --extra ingestion

ARG CRUCIBLE_INGESTION_SPEC=""
RUN if [ -n "$CRUCIBLE_INGESTION_SPEC" ]; then uv pip install --python /app/.venv/bin/python "$CRUCIBLE_INGESTION_SPEC"; fi

# hyperspy writes its config file on first import; create it now so a read-only root filesystem works.
RUN /app/.venv/bin/python -c "import hyperspy.api" && test -f /home/worker/.hyperspy/hyperspyrc


FROM base AS postprocessing

ENV WORKER_KIND=postprocessing
COPY rabbitmq/50-crucible-worker-postprocessing.json /usr/share/crucible/rabbitmq/
USER 10001:10001

COPY --chown=worker:worker pyproject.toml uv.lock .python-version ./
RUN uv sync --locked --extra postprocessing --no-install-project

COPY --chown=worker:worker . .
RUN uv sync --locked --extra postprocessing
