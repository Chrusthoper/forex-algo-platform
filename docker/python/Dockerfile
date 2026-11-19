FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app

WORKDIR /app

# Herramientas minimas para healthchecks/diagnostico.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt requirements-dev.txt ./
RUN pip install --no-cache-dir -r requirements-dev.txt

# Usuario no-root (uid 1000 coincide con el usuario habitual del host).
RUN useradd --create-home --uid 1000 app \
    && mkdir -p /app/results /app/run /app/data /app/config \
    && chown -R app:app /app

COPY --chown=app:app src ./src
COPY --chown=app:app config ./config
COPY --chown=app:app scripts ./scripts
COPY --chown=app:app tests ./tests
COPY --chown=app:app pyproject.toml ./

USER app

CMD ["python", "-m", "src.ingestor.main", "--source", "sim"]
