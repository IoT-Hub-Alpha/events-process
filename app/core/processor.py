import json
import logging
from app.clients.event_api import create_event
from app.models.messages import InternalEventMsg, ExternalEventMsg
from app.tasks.notification_tasks import deliver_notification
from app.tasks.webhook_tasks import dispatch_webhook

logger = logging.getLogger(__name__)


def process_message(raw_value: bytes) -> None:
    """
    Parse Kafka message and process event:
    1. Create event via event-api
    2. Enqueue Celery tasks for actions
    3. Log results
    """
    data = json.loads(raw_value)
    msg_type = data.get("type", "internal")

    try:
        if msg_type == "external":
            msg = ExternalEventMsg(**data)
        else:
            msg = InternalEventMsg(**data)
    except Exception as e:
        logger.exception("message.parse_error", extra={"error": str(e), "data": data})
        return

    # Create event via event-api
    try:
        event_id = create_event(
            rule_id=msg.rule_id,
            device_id=msg.device_id,
            rule_name=getattr(msg, "rule_name", ""),
            device_serial=getattr(msg, "device_serial", ""),
            severity=msg.severity,
            message=msg.message,
            execution_results=[],
            telemetry_snapshot=getattr(msg, "telemetry_snapshot", {}),
        )
        logger.info("event.created", extra={"event_id": event_id})
    except Exception as e:
        logger.exception("event.creation_error", extra={"error": str(e)})
        return

    # Get external recipients for external messages
    external_recipients = getattr(msg, "external_recipients", [])

    # Enqueue tasks for each action in action_config
    for action in msg.action_config:
        try:
            if action.type in ("notification", "alert"):
                deliver_notification.delay(
                    event_id,
                    action.template_id,
                    msg.severity,
                    msg.message,
                    external_recipients,
                )
                logger.info(
                    "task.enqueued",
                    extra={"type": "deliver_notification", "event_id": event_id},
                )
            elif action.type == "webhook" and action.url:
                dispatch_webhook.delay(
                    event_id,
                    action.url,
                    {"event_id": event_id, "severity": msg.severity, "message": msg.message},
                )
                logger.info(
                    "task.enqueued",
                    extra={"type": "dispatch_webhook", "event_id": event_id},
                )
            else:
                logger.info(
                    "action.stub",
                    extra={"type": action.type, "event_id": event_id},
                )
        except Exception as e:
            logger.exception(
                "action.enqueue_error",
                extra={"action_type": action.type, "event_id": event_id, "error": str(e)},
            )
