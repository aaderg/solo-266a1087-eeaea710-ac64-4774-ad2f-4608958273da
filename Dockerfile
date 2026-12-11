FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY common ./common
COPY gateway ./gateway
COPY center ./center

# Non-root, and the state volume is owned by that user.
RUN useradd --system --uid 10001 --home /app app \
    && mkdir -p /data \
    && chown -R app:app /app /data

USER app

EXPOSE 8080 8090

CMD ["python", "-m", "gateway.main"]
