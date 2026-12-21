# tendd — Orthogonal missing-media acquisition and queue self-healer for *arr.
FROM python:3.12-alpine

LABEL org.opencontainers.image.title="tendd" \
      org.opencontainers.image.description="Resilient, orthogonal missing-media planner and queue self-healer for Sonarr and Radarr"

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN apk add --no-cache tzdata \
    && pip install --no-cache-dir --root-user-action=ignore -r /app/requirements.txt

COPY tendd/ /app/tendd/

RUN printf '#!/bin/sh\nexec python3 -m tendd.cli "$@"\n' > /usr/local/bin/tendd \
    && chmod +x /usr/local/bin/tendd

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

EXPOSE 8095

HEALTHCHECK --interval=60s --timeout=15s --start-period=30s --retries=3 \
    CMD ["tendd", "health"]

ENTRYPOINT ["python3", "-m", "tendd.scheduler"]
