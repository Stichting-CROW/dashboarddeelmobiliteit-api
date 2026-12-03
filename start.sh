#!/usr/bin/env bash
exec gunicorn main:app \
  -k uvicorn_worker.UvicornWorker \
  -w "${WEB_CONCURRENCY:-4}" \
  --preload \
  --max-requests "${GUNICORN_MAX_REQUESTS:-2000}" \
  --max-requests-jitter "${GUNICORN_MAX_REQUESTS_JITTER:-200}" \
  --timeout "${GUNICORN_TIMEOUT:-60}" \
  --graceful-timeout "${GUNICORN_GRACEFUL_TIMEOUT:-30}" \
  --keep-alive "${GUNICORN_KEEP_ALIVE:-5}" \
  -b 0.0.0.0:8000
