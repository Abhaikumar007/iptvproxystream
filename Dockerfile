# =============================================================================
# ProxyStream — multi-stage Dockerfile
# Builds a slim image (~120MB) with uv-managed deps.
# Supports linux/amd64 and linux/arm64 (Raspberry Pi 4+, Apple Silicon, etc.)
# =============================================================================
# syntax=docker/dockerfile:1.7

ARG PYTHON_VERSION=3.12-slim

# --- Stage 1: build deps ---------------------------------------------------
FROM python:${PYTHON_VERSION} AS builder

# Install uv (one-line installer, pinned)
ARG UV_VERSION=0.4.0
ADD https://astral.sh/uv/${UV_VERSION}/install.sh /uv-install.sh
RUN sh /uv-install.sh && mv /root/.local/bin/uv /usr/local/bin/uv

WORKDIR /app

# Install deps first (cached layer)
COPY pyproject.toml ./
# uv sync with --no-dev to skip dev deps; --frozen for reproducibility once uv.lock exists
RUN uv sync --no-dev --no-install-project

# --- Stage 2: runtime ------------------------------------------------------
FROM python:${PYTHON_VERSION} AS runtime

# Runtime essentials: libxml2 + libxslt for lxml, curl for healthchecks
RUN apt-get update && apt-get install -y --no-install-recommends \
        libxml2 \
        libxslt1.1 \
        curl \
        ca-certificates \
        tini \
    && rm -rf /var/lib/apt/lists/*

# Non-root user
RUN groupadd -r proxystream && useradd -r -g proxystream -d /app -s /sbin/nologin proxystream

WORKDIR /app

# Copy installed venv from builder
COPY --from=builder /app/.venv /app/.venv
ENV PATH="/app/.venv/bin:${PATH}" \
    VIRTUAL_ENV="/app/.venv" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PROXYSTREAM_SQLITE_PATH=/data/proxystream.db \
    PROXYSTREAM_EPG_CACHE_PATH=/data/epg.xml

# Copy application code
COPY --chown=proxystream:proxystream . /app/

# Create data dir
RUN mkdir -p /data /app/config && chown -R proxystream:proxystream /data /app/config

USER proxystream

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8080/health || exit 1

# tini for proper signal handling (Ctrl-C / docker stop)
ENTRYPOINT ["/usr/bin/tini", "--"]

CMD ["python", "main.py"]
