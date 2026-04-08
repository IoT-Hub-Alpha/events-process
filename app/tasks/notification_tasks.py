import httpx
import logging
from app.tasks.celery_app import app
from app.clients.notification_api import get_template
from app.clients.event_api import update_execution_results
from app.config import get_settings

logger = logging.getLogger(__name__)


@app.task(bind=True, max_retries=3, default_retry_delay=60)
def deliver_notification(self, event_id: int, template_id: int, severity: str, message: str, extra_recipients: list):
    """
    Deliver notification by:
    1. Fetch template from notification-api
    2. Render message with severity and message
    3. Send to all recipients (webhook if enabled, else stub)
    4. Update execution_results via event-api
    """
    settings = get_settings()
    try:
        # Fetch template from notification-api
        template = get_template(template_id)

        # Render message
        message_template = template.get("message_template", message)
        try:
            rendered = message_template.format(severity=severity, message=message)
        except (KeyError, ValueError):
            # If format fails, use message as-is
            rendered = message

        # Collect all recipients
        results = []
        all_recipients = template.get("recipients", []) + (extra_recipients or [])

        for recipient in all_recipients:
            rtype = recipient.get("type")
            try:
                if rtype == "webhook" and settings.webhooks_enabled:
                    httpx.post(
                        recipient["url"],
                        json={"message": rendered, "event_id": event_id},
                        timeout=10.0,
                    )
                    results.append({"type": "webhook", "status": "sent"})
                else:
                    # Stub send for email/sms
                    results.append({"type": rtype, "status": "stub_sent"})
            except Exception as e:
                logger.warning(
                    "recipient.send_error",
                    extra={"recipient_type": rtype, "event_id": event_id, "error": str(e)},
                )
                results.append({"type": rtype, "status": "error", "error": str(e)})

        # Update execution_results via event-api
        update_execution_results(event_id, results)
        logger.info(
            "deliver_notification.done",
            extra={"event_id": event_id, "recipients_count": len(results)},
        )
    except Exception as exc:
        logger.exception(
            "deliver_notification.error",
            extra={"event_id": event_id, "error": str(exc)},
        )
        raise self.retry(exc=exc)
