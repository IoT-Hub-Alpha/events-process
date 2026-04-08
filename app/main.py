import asyncio
import logging
import time
import httpx
from iot_logging import StructuredJsonFormatter
from app.config import get_settings
from app.consumer import start as start_consumer, stop as stop_consumer

# Configure structured logging
logging.basicConfig(level=logging.INFO)
for handler in logging.root.handlers:
    handler.setFormatter(StructuredJsonFormatter())

logger = logging.getLogger(__name__)


def wait_for_service(url: str, name: str, timeout: int = 60):
    """Wait for a service to be ready"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            httpx.get(url, timeout=3.0)
            logger.info(f"{name}.ready")
            return
        except Exception:
            time.sleep(2)
    raise RuntimeError(f"{name} not reachable at {url} after {timeout}s")


async def main():
    """Main entry point"""
    settings = get_settings()

    logger.info("events-process.starting")

    # Wait for dependencies
    try:
        wait_for_service(f"{settings.event_api_url}/health/", "event-api")
        wait_for_service(f"{settings.notification_api_url}/health", "notification-api")
    except RuntimeError as e:
        logger.error(str(e))
        return

    # Start Kafka consumer
    try:
        await start_consumer()
    except KeyboardInterrupt:
        logger.info("events-process.interrupted")
    finally:
        await stop_consumer()


if __name__ == "__main__":
    asyncio.run(main())
