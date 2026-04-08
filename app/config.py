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
