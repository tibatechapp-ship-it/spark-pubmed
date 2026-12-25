# syntax=docker/dockerfile:1.7

# Build dependencies are downloaded only in this stage.
FROM python:3.15-slim AS builder
ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1
WORKDIR /build
COPY pyproject.toml README.md ./
COPY src ./src
RUN python -m pip wheel --wheel-dir /wheelhouse --no-deps .

# Runtime contains only the built SPARK wheel. pip installs from the local wheelhouse, not a package index.
FROM python:3.15-slim AS runtime
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app
COPY --from=builder /wheelhouse /wheelhouse
RUN python -m pip install --no-index --find-links=/wheelhouse spark-retrieval \
    && rm -rf /wheelhouse \
    && useradd --create-home --uid 10001 spark
USER 10001:10001
ENTRYPOINT ["spark"]
CMD ["--help"]
