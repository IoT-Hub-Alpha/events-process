import httpx
import logging
from app.tasks.celery_app import app
from app.clients.event_api import update_execution_results
from app.config import get_settings

logger = logging.getLogger(__name__)


@app.task(bind=True, max_retries=3, default_retry_delay=60)
def dispatch_webhook(self, event_id: int, url: str, payload: dict):
    """
    Dispatch webhook by:
    1. Check if webhooks are enabled
    2. POST to the webhook URL
    3. Update execution_results via event-api
    """
    settings = get_settings()
    if not settings.webhooks_enabled:
        logger.info("webhooks_disabled", extra={"event_id": event_id, "url": url})
        return

    try:
        httpx.post(url, json=payload, timeout=10.0)
        update_execution_results(event_id, [{"type": "webhook", "status": "sent"}])
        logger.info("dispatch_webhook.done", extra={"event_id": event_id, "url": url})
    except Exception as exc:
        logger.exception(
            "dispatch_webhook.error",
            extra={"event_id": event_id, "url": url, "error": str(exc)},
        )
        raise self.retry(exc=exc)
