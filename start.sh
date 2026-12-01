#!/usr/bin/env bash
exec gunicorn -w "${WEB_CONCURRENCY:-4}" -k uvicorn.workers.UvicornWorker -b 0.0.0.0:8000 main:app
