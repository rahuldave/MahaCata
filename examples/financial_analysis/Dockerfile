# Hardened single-container worker image for Financial Analysis (provrun-worker-v1).
FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/code

WORKDIR /code
COPY worker.py /code/worker.py

USER 1000:1000
ENTRYPOINT ["python", "-m", "worker"]
