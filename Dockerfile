# syntax=docker/dockerfile:1

# --- build stage: resolve wheels once -------------------------------------
FROM python:3.12-slim AS wheels
WORKDIR /build
COPY requirements.txt .
RUN pip wheel --no-cache-dir --wheel-dir /wheels -r requirements.txt

# --- runtime: control plane and simulated Job containers share this image ---
# The compose `command` picks the role: gunicorn for `control`, or
# `python -m app.worker_main --role producer|sidecar` for the Job containers.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

COPY --from=wheels /wheels /wheels
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --no-index --find-links=/wheels -r /app/requirements.txt \
    && rm -rf /wheels

WORKDIR /app
COPY app /app/app
COPY scripts /app/scripts

RUN useradd --create-home --uid 10001 drill \
    && mkdir -p /data /home/drill/.gunicorn \
    && chown -R drill:drill /data /app /home/drill
USER drill

# Control plane listens here; worker roles only poll the control plane.
EXPOSE 8080
ENV DRILL_DATA_DIR=/data \
    DRILL_WORKER_TOKEN=local-drill-worker \
    DRILL_SCHEDULER=0 \
    HOME=/home/drill

# No image-level HEALTHCHECK: only the `control` service listens on 8080.
# Its healthcheck is declared in docker-compose.yml; the producer/sidecar
# services are long-polling workers and would fail an HTTP probe.

CMD ["gunicorn", "--bind", "0.0.0.0:8080", "--workers", "1", "--threads", "8", \
     "--access-logfile", "-", "app.wsgi:app"]
