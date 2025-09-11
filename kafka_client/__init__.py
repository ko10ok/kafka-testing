import os

# Backend selection: default in-memory; set KAFKA_BACKEND=aiokafka to use aiokafka backend.
_USE_AIO = os.getenv('KAFKA_BACKEND', 'memory').lower() == 'aiokafka'

try:
    if _USE_AIO:
        from .aiokafka_client import AiokafkaBackendClient as KafkaClient  # type: ignore
    else:
        from .kafka_client import KafkaClient  # type: ignore
except Exception:
    from .kafka_client import KafkaClient  # fallback

from .kafka_client import KafkaMessage, KafkaRecord, ResultKafkaMessage  # shared types
from .topic import KafkaTopic
from .helpers import ConsumerOffsetsStore

__all__ = [
    'KafkaClient', 'KafkaTopic', 'KafkaMessage', 'KafkaRecord', 'ResultKafkaMessage', 'ConsumerOffsetsStore'
]
