from celery import Celery
from app.config import get_settings

settings = get_settings()
app = Celery("events_process", broker=settings.redis_url, backend=settings.redis_url)
app.conf.task_serializer = "json"
app.conf.result_serializer = "json"
app.conf.accept_content = ["json"]
