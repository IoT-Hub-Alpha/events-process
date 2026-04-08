import httpx
from app.config import get_settings


def create_event(
    rule_id: str,
    device_id: str,
    rule_name: str,
    device_serial: str,
    severity: str,
    message: str,
    execution_results: list,
    telemetry_snapshot: dict,
) -> int:
    """POST /v1/events/ → returns event_id (int)"""
    settings = get_settings()
    resp = httpx.post(
        f"{settings.event_api_url}/v1/events/",
        json={
            "rule_id": rule_id,
            "device_id": device_id,
            "rule_name": rule_name,
            "device_serial": device_serial,
            "severity": severity,
            "message": message,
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
