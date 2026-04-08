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
    severity: str = Field(default="info", alias="severy")  # handle typo in Java service
    message: str = ""
    action_config: list[ActionConfig] = Field(default_factory=list)
    external_recipients: list[dict] = Field(default_factory=list)

    class Config:
        populate_by_name = True
