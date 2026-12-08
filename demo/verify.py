"""Send an event, retry it, and verify MongoDB preserved its first record."""

import json
import os
import time
from datetime import datetime, timezone
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

from pymongo import MongoClient


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def now():
    return datetime.now(timezone.utc).isoformat()


def post(events, *, key=None, count=None):
    batch = {"sent_at": now(), "count": len(events) if count is None else count, "events": events}
    headers = {"Content-Type": "application/json"}
    if key is not None:
        headers["X-API-Key"] = key
    request = Request(
        "http://127.0.0.1:8000/v1/events", data=json.dumps(batch).encode(), headers=headers,
    )
    try:
        with urlopen(request, timeout=15) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        with error:
            return error.code, json.load(error)


def wait_for(events, event_id):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        document = events.find_one({"_id": event_id})
        if document is not None:
            return document
        time.sleep(1)
    raise RuntimeError(f"Event {event_id} did not reach MongoDB. Check docker compose logs stream.")


def main():
    event = {
        "event_id": str(uuid4()), "user_id": str(uuid4()), "session_id": str(uuid4()),
        "schema_version": 1, "event_time": now(), "seq": 1, "event_type": "practice_attempt",
        "source": "practice", "lesson_id": "demo-lesson", "word": "coffee", "attempt": 1,
        "device": "demo", "app_version": "demo", "model_version": "demo",
    }
    marker = {**event, "event_id": str(uuid4()), "event_time": now(), "seq": 2, "attempt": 2}
    key = os.environ["DEMO_API_KEY"]
    require(post([event])[0] == 401, "Expected the API to reject a missing API key")
    require(post([event], key=key, count=2)[0] == 422, "Expected batch count validation")
    require(post([event], key=key) == (202, {"accepted": 1}), "First event was not acknowledged")
    with MongoClient(os.environ["MONGO_URI"], serverSelectionTimeoutMS=5000) as mongo:
        events = mongo[os.environ["MONGO_DATABASE"]]["events"]
        first_document = wait_for(events, event["event_id"])
        require(
            post([event, marker], key=key) == (202, {"accepted": 2}),
            "Retry and follow-up event were not acknowledged",
        )
        # The follow-up shares the partition and is published after the retry.
        follow_up = wait_for(events, marker["event_id"])
        require(follow_up["offset"] >= first_document["offset"] + 2, "Expected the retry to occupy an offset")
        records = events.find(
            {"topic": first_document["topic"], "offset": {"$gte": first_document["offset"], "$lt": follow_up["offset"]}},
            {"payload": 1},
        )
        matching_records = sum(json.loads(record["payload"])["event_id"] == event["event_id"] for record in records)
        require(matching_records == 1, "Expected one stored payload for the retried event")
        require(events.find_one({"_id": event["event_id"]}) == first_document, "Retry changed the first record")
        print("PASS: missing API key rejected; invalid batch rejected.")
        print(f"PASS: original at offset {first_document['offset']}; follow-up at offset {follow_up['offset']}.")
        print("PASS: retry left one MongoDB document with the original offset and payload.")


if __name__ == "__main__":
    main()
