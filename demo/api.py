"""Local entry point for the P3 learning-event contract and publisher."""

import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from secrets import compare_digest

from fastapi import FastAPI, Header, HTTPException

from kafka_delivery import DeliveryUnavailable, KafkaPublisher
from learning_events import EventBatch

publisher = KafkaPublisher(os.environ["KAFKA_BOOTSTRAP_SERVERS"], os.environ["KAFKA_TOPIC"])
api_key = os.environ["DEMO_API_KEY"].encode("utf-8")


@asynccontextmanager
async def lifespan(_app):
    try:
        yield
    finally:
        await publisher.close()


app = FastAPI(title="KSL Board local event API", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/v1/events", status_code=202)
async def accept_events(batch: EventBatch, x_api_key: str = Header(default="")):
    if not compare_digest(x_api_key.encode("utf-8"), api_key):
        raise HTTPException(status_code=401, detail="Invalid API key")
    received_at = datetime.now(timezone.utc).isoformat()
    try:
        await publisher.publish(batch, received_at)
    except DeliveryUnavailable as exc:
        raise HTTPException(status_code=503, detail="Kafka did not acknowledge the batch") from exc
    return {"accepted": batch.count}
