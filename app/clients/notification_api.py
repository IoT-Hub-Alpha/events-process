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
