import asyncio
import logging
from iot_kafka.consumer import IoTKafkaConsumer
from app.config import get_settings
from app.core.processor import process_message

logger = logging.getLogger(__name__)

_consumer = None
_running = False


async def start():
    """Start Kafka consumer loop in asyncio"""
    global _consumer, _running
    settings = get_settings()
    _consumer = IoTKafkaConsumer(group_id=settings.kafka_consumer_group)
    _consumer.subscribe([settings.kafka_topic_event])
    _running = True

    logger.info(
        "kafka_consumer.started",
        extra={
            "bootstrap_servers": settings.kafka_bootstrap_servers,
            "topic": settings.kafka_topic_event,
            "group": settings.kafka_consumer_group,
        },
    )

    loop = asyncio.get_event_loop()
    while _running:
        # Non-blocking consume via run_in_executor
        msgs = await loop.run_in_executor(
            None, lambda: _consumer.consume(num_messages=10, timeout=1.0)
        )

        for msg in msgs or []:
            if msg.error():
                logger.error("kafka.error", extra={"error": str(msg.error())})
                continue

            try:
                process_message(msg.value())
                # Commit after processing to ensure reliability
                _consumer.commit(asynchronous=False)
            except Exception as e:
                logger.exception(
                    "message.processing_error",
                    extra={"topic": msg.topic(), "partition": msg.partition(), "error": str(e)},
                )


async def stop():
    """Stop Kafka consumer loop"""
    global _running, _consumer
    logger.info("kafka_consumer.stopping")
    _running = False
    if _consumer:
        _consumer.close()
        logger.info("kafka_consumer.stopped")
