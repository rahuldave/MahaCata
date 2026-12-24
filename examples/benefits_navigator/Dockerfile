# Hardened single-container worker image for Benefits Navigator (provrun-worker-v1).
FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/code/src

WORKDIR /code
COPY --chmod=a+rX src/ /code/src/

USER 1000:1000
ENTRYPOINT ["python", "-m", "benefits_navigator.worker"]
