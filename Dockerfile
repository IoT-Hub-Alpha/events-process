FROM python:3.13-slim AS builder
WORKDIR /build
RUN apt-get update && apt-get install -y --no-install-recommends git build-essential
RUN python -m venv /venv
ENV PATH="/venv/bin:$PATH"
COPY services/events-process/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

FROM python:3.13-slim
COPY --from=builder /venv /venv
ENV PATH="/venv/bin:$PATH"
WORKDIR /app
COPY services/events-process/app ./app
# Default: Kafka consumer. Override with celery worker CMD in compose.
CMD ["python", "-m", "app.main"]
