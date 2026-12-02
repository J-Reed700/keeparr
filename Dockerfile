# keeparr — Orthogonal missing-media acquisition and queue self-healer for *arr.
FROM python:3.12-alpine

LABEL org.opencontainers.image.title="keeparr" \
      org.opencontainers.image.description="Resilient, orthogonal missing-media planner and queue self-healer for Sonarr and Radarr"

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN apk add --no-cache tzdata \
    && pip install --no-cache-dir --root-user-action=ignore -r /app/requirements.txt

COPY keeparr/ /app/keeparr/

RUN printf '#!/bin/sh\nexec python3 -m keeparr.cli "$@"\n' > /usr/local/bin/keeparr \
    && chmod +x /usr/local/bin/keeparr

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

EXPOSE 8095

HEALTHCHECK --interval=60s --timeout=15s --start-period=30s --retries=3 \
    CMD ["keeparr", "health"]

ENTRYPOINT ["python3", "-m", "keeparr.scheduler"]
