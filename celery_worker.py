from celery import Celery
from core.config import settings

# 1. Instantiate the Celery application
# 'include' registers tasks in tasks/pipeline.py so the worker knows they exist on startup
celery = Celery(
    "fintech_tasks",
    broker=settings.REDIS_URL,
    backend=settings.REDIS_URL,
    include=["tasks.pipeline"]
)

# 2. Apply standard Celery configurations
celery.conf.update(
    # Strict JSON serialization configuration to prevent security risks associated with pickle
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    timezone="UTC",
    enable_utc=True,
    # Configure task prefetching to 1 to evenly distribute short/medium jobs among concurrent workers
    worker_prefetch_multiplier=1,
)

if __name__ == "__main__":
    celery.start()
