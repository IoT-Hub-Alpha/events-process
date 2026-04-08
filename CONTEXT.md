# events-process — Implementation Context

Self-contained microservice. Reads `event.topic` from Kafka, creates events via HTTP to `event-api`, enqueues Celery tasks to Redis for notification delivery with retry. **No direct DB access.**

---

## Two Containers, One Image

| Container | CMD | Role |
|-----------|-----|------|
| `events-process` | `python -m app.main` | Kafka consumer loop |
| `events-process-worker` | `celery -A app.tasks.celery_app worker --loglevel=info --concurrency=4` | Celery task executor |

---

## HTTP API Dependencies

### event-api (`http://event-api:8012`)

| Method | Endpoint | Purpose |
|--------|----------|---------|
| POST | `/v1/events/` | Create event → returns `{"data": {"id": N}}` |
| PUT | `/v1/events/{id}/` | Update `execution_results` after delivery |

**POST body:**
```json
{
  "rule_id": "<uuid>",
  "device_id": "<uuid>",
  "rule_name": "High Temp",
  "device_serial": "TEMP-01",
  "severity": "warning",
  "message": "Rule triggered",
  "execution_results": [],
  "telemetry_snapshot": {}
}
```

Schema note: `events` table has `rule_id`, `device_id`, `rule_name`, `device_serial` as direct columns (no FK to rules table). `execution_results` is JSONB.

### notification-api (`http://notification-api:8015`)

| Method | Endpoint | Purpose |
|--------|----------|---------|
| GET | `/v1/notifications/notification_template/?notif_template_id={id}` | Fetch template + recipients |

Note: No POST endpoint for notification deliveries — track results in `event.execution_results` via event-api PUT.

---

## Kafka Message Formats (`event.topic`)

**Internal** (from `rules_consumer` in monolith):
```json
{
  "type": "internal",
  "rule_id": "<uuid>",
  "device_id": "<uuid>",
  "severity": "warning",
  "message": "...",
  "telemetry_snapshot": {},
  "action_config": [{"type": "notification", "template_id": 5}]
}
```
Contract note: `rules_consumer` must embed `action_config` in internal messages — this is a required contract update.

**External** (from Java `rule_engine`):
```json
{
  "type": "external",
  "rule_id": "<string>",
  "device_id": "<string>",
  "severy": "warning",
  "action_config": [{"type": "notification", "template_id": 5}],
  "external_recipients": [{"type": "webhook", "url": "..."}]
}
```
Note: `"severy"` is a known typo in the Java service — handle both `severity` and `severy`.

---

## Files to Create

```
services/events-process/
├── app/
│   ├── __init__.py
│   ├── main.py                    # Entry: wait for deps, start Kafka consumer loop
│   ├── config.py                  # pydantic-settings Settings
│   ├── consumer.py                # IoTKafkaConsumer loop via run_in_executor
│   ├── models/
│   │   ├── __init__.py
│   │   └── messages.py            # InternalEventMsg, ExternalEventMsg (Pydantic)
│   ├── clients/
│   │   ├── __init__.py
│   │   ├── event_api.py           # create_event(), update_execution_results()
│   │   └── notification_api.py    # get_template()
│   ├── core/
│   │   ├── __init__.py
│   │   └── processor.py           # parse → create event → enqueue tasks
│   └── tasks/
│       ├── __init__.py
│       ├── celery_app.py          # Celery app instance
│       ├── notification_tasks.py  # deliver_notification task
│       └── webhook_tasks.py       # dispatch_webhook task
├── requirements.txt
├── Dockerfile
└── .env.example
```

---

## `app/config.py`

```python
from pydantic_settings import BaseSettings
from pydantic import Field

class Settings(BaseSettings):
    kafka_bootstrap_servers: str = Field(default="kafka:9092", alias="KAFKA_BOOTSTRAP_SERVERS")
    kafka_topic_event: str = Field(default="event.topic", alias="KAFKA_TOPIC_EVENT")
    kafka_consumer_group: str = Field(default="events-process", alias="KAFKA_CONSUMER_GROUP")
    kafka_security_protocol: str = Field(default="PLAINTEXT", alias="KAFKA_SECURITY_PROTOCOL")
    event_api_url: str = Field(default="http://event-api:8012", alias="EVENT_API_URL")
    notification_api_url: str = Field(default="http://notification-api:8015", alias="NOTIFICATION_API_URL")
    redis_url: str = Field(default="redis://redis:6379/0", alias="REDIS_URL")
    webhooks_enabled: bool = Field(default=False, alias="WEBHOOKS_ENABLED")

    class Config:
        env_file = ".env"
        case_sensitive = False

_settings = None
def get_settings() -> Settings:
    global _settings
    if _settings is None:
        _settings = Settings()
    return _settings
```

---

## `app/models/messages.py`

```python
from pydantic import BaseModel, Field
from typing import Any

class ActionConfig(BaseModel):
    type: str  # "notification", "webhook", "alert", "stop_machine", "command"
    template_id: int | None = None
    url: str | None = None

class InternalEventMsg(BaseModel):
    type: str = "internal"
    rule_id: str
    device_id: str
    rule_name: str = ""
    device_serial: str = ""
    severity: str = "info"
    message: str = ""
    telemetry_snapshot: dict = Field(default_factory=dict)
    action_config: list[ActionConfig] = Field(default_factory=list)

class ExternalEventMsg(BaseModel):
    type: str = "external"
    rule_id: str
    device_id: str
    severity: str = Field(default="info", alias="severy")  # handle typo
    message: str = ""
    action_config: list[ActionConfig] = Field(default_factory=list)
    external_recipients: list[dict] = Field(default_factory=list)

    class Config:
        populate_by_name = True
```

---

## `app/clients/event_api.py`

```python
import httpx
from app.config import get_settings

def create_event(rule_id, device_id, rule_name, device_serial, severity, message,
                 execution_results, telemetry_snapshot) -> int:
    """POST /v1/events/ → returns event_id (int)"""
    settings = get_settings()
    resp = httpx.post(
        f"{settings.event_api_url}/v1/events/",
        json={
            "rule_id": rule_id, "device_id": device_id,
            "rule_name": rule_name, "device_serial": device_serial,
            "severity": severity, "message": message,
            "execution_results": execution_results,
            "telemetry_snapshot": telemetry_snapshot,
        },
        timeout=10.0,
    )
    resp.raise_for_status()
    return resp.json()["data"]["id"]

def update_execution_results(event_id: int, results: list) -> None:
    """PUT /v1/events/{id}/ with execution_results"""
    settings = get_settings()
    resp = httpx.put(
        f"{settings.event_api_url}/v1/events/{event_id}/",
        json={"execution_results": results},
        timeout=10.0,
    )
    resp.raise_for_status()
```

---

## `app/clients/notification_api.py`

```python
import httpx
from app.config import get_settings

def get_template(template_id: int) -> dict:
    """GET /v1/notifications/notification_template/?notif_template_id={id}"""
    settings = get_settings()
    resp = httpx.get(
        f"{settings.notification_api_url}/v1/notifications/notification_template/",
        params={"notif_template_id": template_id},
        timeout=10.0,
    )
    resp.raise_for_status()
    return resp.json()
```

---

## `app/core/processor.py` — Processing Pipeline

```
event.topic message
  → parse InternalEventMsg | ExternalEventMsg
  → POST event-api /v1/events/ → event_id
  → for each action in action_config:
      "notification" | "alert":
        deliver_notification.delay(event_id, template_id, severity, message, external_recipients)
      "webhook":
        dispatch_webhook.delay(event_id, url, webhook_payload)
      "stop_machine" | "command":
        log only (no device control API exists yet)
  → consumer.commit()   ← commit after enqueuing (tasks run async)
```

```python
import json
import logging
from app.clients.event_api import create_event
from app.tasks.notification_tasks import deliver_notification
from app.tasks.webhook_tasks import dispatch_webhook

logger = logging.getLogger(__name__)

def process_message(raw_value: bytes) -> None:
    data = json.loads(raw_value)
    msg_type = data.get("type", "internal")

    if msg_type == "external":
        from app.models.messages import ExternalEventMsg
        msg = ExternalEventMsg(**data)
    else:
        from app.models.messages import InternalEventMsg
        msg = InternalEventMsg(**data)

    event_id = create_event(
        rule_id=msg.rule_id, device_id=msg.device_id,
        rule_name=getattr(msg, "rule_name", ""),
        device_serial=getattr(msg, "device_serial", ""),
        severity=msg.severity, message=msg.message,
        execution_results=[], telemetry_snapshot=getattr(msg, "telemetry_snapshot", {}),
    )
    logger.info("event.created", extra={"event_id": event_id})

    external_recipients = getattr(msg, "external_recipients", [])

    for action in msg.action_config:
        if action.type in ("notification", "alert"):
            deliver_notification.delay(
                event_id, action.template_id, msg.severity, msg.message, external_recipients
            )
            logger.info("task.enqueued deliver_notification", extra={"event_id": event_id})
        elif action.type == "webhook" and action.url:
            dispatch_webhook.delay(event_id, action.url, {"event_id": event_id, "severity": msg.severity})
            logger.info("task.enqueued dispatch_webhook", extra={"event_id": event_id})
        else:
            logger.info("action.stub", extra={"type": action.type, "event_id": event_id})
```

---

## `app/tasks/celery_app.py`

```python
from celery import Celery
from app.config import get_settings

settings = get_settings()
app = Celery("events_process", broker=settings.redis_url, backend=settings.redis_url)
app.conf.task_serializer = "json"
app.conf.result_serializer = "json"
app.conf.accept_content = ["json"]
```

---

## `app/tasks/notification_tasks.py`

```python
from app.tasks.celery_app import app
from app.clients.notification_api import get_template
from app.clients.event_api import update_execution_results
from app.config import get_settings
import httpx, logging

logger = logging.getLogger(__name__)

@app.task(bind=True, max_retries=3, default_retry_delay=60)
def deliver_notification(self, event_id, template_id, severity, message, extra_recipients):
    settings = get_settings()
    try:
        template = get_template(template_id)
        rendered = template.get("message_template", message).format(
            severity=severity, message=message
        )
        results = []
        all_recipients = template.get("recipients", []) + (extra_recipients or [])
        for recipient in all_recipients:
            rtype = recipient.get("type")
            if rtype == "webhook" and settings.webhooks_enabled:
                httpx.post(recipient["url"], json={"message": rendered, "event_id": event_id}, timeout=10.0)
                results.append({"type": "webhook", "status": "sent"})
            else:
                results.append({"type": rtype, "status": "stub_sent"})
        update_execution_results(event_id, results)
        logger.info("deliver_notification.done", extra={"event_id": event_id, "results": results})
    except Exception as exc:
        raise self.retry(exc=exc)
```

---

## `app/tasks/webhook_tasks.py`

```python
from app.tasks.celery_app import app
from app.clients.event_api import update_execution_results
from app.config import get_settings
import httpx, logging

logger = logging.getLogger(__name__)

@app.task(bind=True, max_retries=3, default_retry_delay=60)
def dispatch_webhook(self, event_id, url, payload):
    settings = get_settings()
    if not settings.webhooks_enabled:
        return
    try:
        httpx.post(url, json=payload, timeout=10.0)
        update_execution_results(event_id, [{"type": "webhook", "status": "sent"}])
        logger.info("dispatch_webhook.done", extra={"event_id": event_id})
    except Exception as exc:
        raise self.retry(exc=exc)
```

---

## `app/consumer.py`

Pattern from `services/websocket/app/kafka_consumer.py` — asyncio `run_in_executor`:

```python
import asyncio, logging
from iot_kafka.consumer import IoTKafkaConsumer
from app.config import get_settings
from app.core.processor import process_message

logger = logging.getLogger(__name__)
_consumer = None
_running = False

async def start():
    global _consumer, _running
    settings = get_settings()
    _consumer = IoTKafkaConsumer(group_id=settings.kafka_consumer_group)
    _consumer.subscribe([settings.kafka_topic_event])
    _running = True
    loop = asyncio.get_event_loop()
    while _running:
        msgs = await loop.run_in_executor(None, lambda: _consumer.consume(num_messages=10, timeout=1.0))
        for msg in (msgs or []):
            if msg.error():
                logger.error("kafka.error", extra={"error": str(msg.error())})
                continue
            try:
                process_message(msg.value())
            except Exception as e:
                logger.exception("message.processing_error", extra={"error": str(e)})

async def stop():
    global _running
    _running = False
    if _consumer:
        _consumer.close()
```

---

## `app/main.py`

```python
import asyncio, logging, httpx, time
from app.consumer import start as start_consumer
from app.config import get_settings

logger = logging.getLogger(__name__)

def wait_for_service(url: str, name: str, timeout: int = 60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            httpx.get(url, timeout=3.0)
            logger.info(f"{name}.ready")
            return
        except Exception:
            time.sleep(2)
    raise RuntimeError(f"{name} not reachable at {url}")

async def main():
    settings = get_settings()
    wait_for_service(f"{settings.event_api_url}/health/", "event-api")
    wait_for_service(f"{settings.notification_api_url}/health", "notification-api")
    logger.info("events-process.starting")
    await start_consumer()

if __name__ == "__main__":
    asyncio.run(main())
```

---

## `requirements.txt`

```
git+https://github.com/IoT-Hub-Alpha/kafka-consumer-producer-lib.git@v1.0
git+https://github.com/IoT-Hub-Alpha/logging-lib.git@dev
pydantic-settings==2.1.0
httpx==0.27.0
celery==5.3.6
redis==5.0.1
```

---

## `Dockerfile` (two-stage, `context: .` monorepo root)

```dockerfile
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
# Default: Kafka consumer. Override CMD for Celery worker.
CMD ["python", "-m", "app.main"]
```

---

## `.env.example`

```env
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
KAFKA_TOPIC_EVENT=event.topic
KAFKA_CONSUMER_GROUP=events-process
KAFKA_SECURITY_PROTOCOL=PLAINTEXT
EVENT_API_URL=http://event-api:8012
NOTIFICATION_API_URL=http://notification-api:8015
REDIS_URL=redis://redis:6379/0
WEBHOOKS_ENABLED=false
```

---

## `docker-compose.yml` Additions

```yaml
  event-api:
    build:
      context: services/event-api
    container_name: iot_hub_event_api
    restart: unless-stopped
    env_file: .env
    ports:
      - "8012:8012"
    depends_on:
      db:
        condition: service_healthy
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8012/health/"]
      interval: 30s
      timeout: 10s
      retries: 3
    networks:
      - iot_hub_net

  notification-api:
    build:
      context: services/notification-api
    container_name: iot_hub_notification_api
    restart: unless-stopped
    env_file: .env
    ports:
      - "8015:8015"
    depends_on:
      db:
        condition: service_healthy
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8015/health"]
      interval: 30s
      timeout: 10s
      retries: 3
    networks:
      - iot_hub_net

  events-process:
    build:
      context: .
      dockerfile: services/events-process/Dockerfile
    container_name: iot_hub_events_process
    restart: unless-stopped
    env_file: .env
    environment:
      EVENT_API_URL: http://event-api:8012
      NOTIFICATION_API_URL: http://notification-api:8015
      REDIS_URL: redis://redis:6379/0
    depends_on:
      kafka-init:
        condition: service_completed_successfully
      event-api:
        condition: service_healthy
      notification-api:
        condition: service_healthy
      redis:
        condition: service_healthy
    networks:
      - iot_hub_net

  events-process-worker:
    build:
      context: .
      dockerfile: services/events-process/Dockerfile
    container_name: iot_hub_events_process_worker
    restart: unless-stopped
    command: celery -A app.tasks.celery_app worker --loglevel=info --concurrency=4
    env_file: .env
    environment:
      EVENT_API_URL: http://event-api:8012
      NOTIFICATION_API_URL: http://notification-api:8015
      REDIS_URL: redis://redis:6379/0
    depends_on:
      event-api:
        condition: service_healthy
      notification-api:
        condition: service_healthy
      redis:
        condition: service_healthy
    networks:
      - iot_hub_net

  redis:
    image: redis:7-alpine
    container_name: iot_hub_redis
    restart: unless-stopped
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 10s
      timeout: 5s
      retries: 3
    networks:
      - iot_hub_net
```

---

## Verification Steps

```bash
# 1. Build
docker compose build events-process

# 2. Start stack
docker compose up event-api notification-api redis events-process events-process-worker

# 3. Publish test event
docker compose exec kafka kafka-console-producer \
  --bootstrap-server localhost:9092 --topic event.topic <<< \
  '{"type":"external","rule_id":"r1","device_id":"00000000-0000-0000-0000-000000000001","severity":"warning","message":"Test","action_config":[{"type":"notification","template_id":1}],"external_recipients":[]}'

# 4. Check consumer logs
docker compose logs events-process
# expect: event.created event_id=1, task.enqueued deliver_notification

# 5. Check worker logs
docker compose logs events-process-worker
# expect: deliver_notification event_id=1 status=stub_sent

# 6. Verify event updated
curl http://localhost:8012/v1/events/1/
# expect: execution_results populated

# 7. Ack the event
curl -X POST http://localhost:8012/v1/events/1/ack/
```

---

## Key Constraints

- No direct DB access (no psycopg2, no Django ORM)
- Celery + Redis are self-contained within this microservice (not shared with other projects)
- `context: .` in Dockerfile build (monorepo root) — needed for git installs
- `notification-api` has no POST for deliveries — results stored in `event.execution_results` via event-api
- Internal messages require `action_config` embedded by `rules_consumer` (contract update needed in monolith)
- Handle both `severity` and `severy` fields from external (Java) messages