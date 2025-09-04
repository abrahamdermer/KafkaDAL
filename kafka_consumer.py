import json
from typing import  Any
from kafka.errors import KafkaError as KafkaLibError
from .exceptions import ConsumerError
from .i_consumer import IConsumer, MessageHandler
from .kafka_connect import KafkaConnect


def _decode(raw:Any) -> Any:
    if raw is None or not isinstance(raw,bytes):
        return raw
    try:
        return json.loads(raw.decode("utf-8"))
    except Exception:
        return raw.decode("utf-8", errors="replace")

class KafkaConsumerRepo(IConsumer):
    """High-level consumer wrapper using kafka.KafkaConsumer."""

    def __init__(self, conn:KafkaConnect|None = None) -> None:
        self._conn = conn or KafkaConnect()
        self._consumer = self._conn.get_consumer()

    def subscribe(self, topics: str|list[str]) -> None:
        if isinstance(topics ,str):
            topics = [topics]
        self._consumer.subscribe(topics)


    def listen(self, on_message: MessageHandler) -> None:
        try:
            for msg in self._consumer:
                value = _decode(msg.value)
                on_message(msg.topic, value)
        except KafkaLibError as exc:
            raise ConsumerError(f"Consumer listen failed: {exc}") from exc
        finally:
            self.close()


    def close(self) -> None:
        try:
            self._consumer.close()
        except Exception:
            pass