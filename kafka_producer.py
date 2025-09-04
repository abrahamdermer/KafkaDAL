import json
from typing import Any
from kafka.errors import KafkaError as KafkaLibError
from .exceptions import ProducerError
from .i_producer import IProducer
from .kafka_connect import KafkaConnect
from . import config

def _encode_value(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False).encode("utf-8")



class KafkaProducerRepo(IProducer):
    """High-level producer wrapper using kafka.KafkaProducer."""

    def __init__(self, conn:KafkaConnect= None) -> None:
        self._conn = conn or KafkaConnect()
        self._producer = self._conn.get_producer()

    def send(self,topic: str,value: Any,) -> None:
        try:
            future = self._producer.send(topic=topic,value=_encode_value(value),)
            future.get(timeout=30)
        except KafkaLibError as exc:
            raise ProducerError(f"Failed to send message to topic '{topic}': {exc}") from exc

    def flush(self) -> None:
        self._producer.flush()

    def close(self) -> None:
        try:
            self._producer.flush()
        finally:
            self._producer.close()
