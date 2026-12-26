FROM scratch AS uv_cache
FROM scratch AS prebuilt_venv

FROM python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64 AS runtime

ARG UV_OFFLINE=0
ARG UV_DEFAULT_INDEX=""
ARG GIT_COMMIT_SHA=unknown
ARG APP_VERSION=0.1.0

LABEL org.opencontainers.image.title="loom-rag" \
      org.opencontainers.image.version="${APP_VERSION}" \
      org.opencontainers.image.revision="${GIT_COMMIT_SHA}"

COPY --from=ghcr.io/astral-sh/uv:0.11.16@sha256:88bc6eb1ccd4b82efd0e1b530caffabddf50dc2bf612e66c14ea25b8ee8a4d3d /uv /uvx /bin/

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH="/app" \
    PATH="/app/.venv/bin:$PATH" \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PYTHON="/usr/local/bin/python3.12" \
    HF_HUB_OFFLINE=1 \
    TRANSFORMERS_OFFLINE=1 \
    KB_OFFLINE_STRICT=true \
    KB_CONSOLE_DIST_DIR="web/dist"

WORKDIR /app

COPY pyproject.toml uv.lock ./

RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,from=uv_cache,source=.,target=/tmp/uv-cache-ext,rw \
    --mount=type=bind,from=prebuilt_venv,source=.,target=/tmp/prebuilt-venv,readonly \
    --mount=type=bind,source=.,target=/tmp/build-ctx,readonly \
    if [ -d /tmp/build-ctx/vendor/wheels ] && [ -n "$(ls -A /tmp/build-ctx/vendor/wheels 2>/dev/null)" ]; then \
        uv sync --frozen --no-dev --no-install-project --offline --no-index --find-links /tmp/build-ctx/vendor/wheels; \
    elif [ -d /tmp/prebuilt-venv/lib/python3.12/site-packages ]; then \
        uv venv /app/.venv --python /usr/local/bin/python3.12 --no-project && \
        cp -a /tmp/prebuilt-venv/lib/python3.12/site-packages/. /app/.venv/lib/python3.12/site-packages/ && \
        for binfile in /tmp/prebuilt-venv/bin/*; do \
            base="$(basename "${binfile}")"; \
            case "${base}" in \
                python*|activate*|Activate*|pydoc*|pip*) continue ;; \
            esac; \
            if [ -f "${binfile}" ] && [ ! -L "${binfile}" ]; then \
                sed '1s|^#!.*python.*|#!/app/.venv/bin/python|' "${binfile}" > "/app/.venv/bin/${base}" && \
                chmod +x "/app/.venv/bin/${base}"; \
            fi; \
        done && \
        rm -f /app/.venv/lib/python3.12/site-packages/_editable_impl_loom_rag.pth /app/.venv/lib/python3.12/site-packages/loom_rag.pth; \
    elif [ -n "$(ls -A /tmp/uv-cache-ext 2>/dev/null)" ]; then \
        UV_CACHE_DIR=/tmp/uv-cache-ext uv sync --frozen --no-dev --no-install-project --offline; \
    elif [ "${UV_OFFLINE}" = "1" ]; then \
        uv sync --frozen --no-dev --no-install-project --offline; \
    elif [ -n "${UV_DEFAULT_INDEX}" ]; then \
        UV_DEFAULT_INDEX="${UV_DEFAULT_INDEX}" uv sync --frozen --no-dev --no-install-project; \
    else \
        uv sync --frozen --no-dev --no-install-project; \
    fi

COPY alembic.ini ./
COPY migrations/ ./migrations/
COPY pipelines/ ./pipelines/
COPY app/ ./app/
COPY scripts/ ./scripts/
COPY web/dist/ ./web/dist/
COPY tests/fixtures/pr01_baseline/ ./tests/fixtures/pr01_baseline/

RUN python scripts/pr02_runtime.py verify-lockfile \
    --uv-lock /app/uv.lock \
    --write-metadata /app/BUILD_METADATA.json \
    --git-sha "${GIT_COMMIT_SHA}" \
    --app-version "${APP_VERSION}"

RUN groupadd --gid 10001 appuser \
    && useradd --uid 10001 --gid 10001 --create-home --shell /bin/bash appuser \
    && mkdir -p /app/.loom_storage /tmp/loom-rag \
    && chmod 644 /app/BUILD_METADATA.json \
    && chown appuser:appuser /app /app/BUILD_METADATA.json \
    && chown -R appuser:appuser /app/.loom_storage /tmp/loom-rag

USER appuser

EXPOSE 8080

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8080"]
