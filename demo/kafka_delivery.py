"""Kafka delivery for learning events."""
import asyncio
import json

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError


class DeliveryUnavailable(Exception):
    """The complete batch could not be acknowledged."""


class KafkaPublisher:
    def __init__(self, bootstrap_servers, topic):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.producer = None
        self.start_lock = asyncio.Lock()

    async def get_producer(self):
        async with self.start_lock:
            if self.producer is None:
                producer = AIOKafkaProducer(
                    bootstrap_servers=self.bootstrap_servers, acks="all", request_timeout_ms=4000
                )
                try:
                    await producer.start()
                except (Exception, asyncio.CancelledError):
                    await producer.stop()
                    raise
                self.producer = producer
            return self.producer

    async def publish(self, batch, received_at):
        if not self.bootstrap_servers:
            raise DeliveryUnavailable
        try:
            async with asyncio.timeout(10):
                producer = await self.get_producer()
                for event in batch.events:
                    record = event.model_dump(mode="json", exclude_none=True)
                    record.update(sent_at=batch.sent_at, received_at=received_at)
                    await producer.send_and_wait(
                        self.topic,
                        json.dumps(record, allow_nan=False).encode("utf-8"),
                        key=str(event.user_id).encode("ascii"),
                    )
        except (KafkaError, OSError, TimeoutError) as exc:
            raise DeliveryUnavailable from exc

    async def close(self):
        if self.producer is not None:
            await self.producer.stop()
