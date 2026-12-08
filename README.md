# KSL Board | Backend and Streaming Pipeline

**My role: Main server engineer (AWS deployment, event ingestion, and stream processing)**

KSL Board is a team-built iOS and Android app for learning Korean Sign Language. Learners watch a reference movement, practise the sign in front of their phone camera, and get recognition feedback on the device. The app records practice attempts and recognition results so the team can see which signs learners practise and where recognition fails.

I was responsible for the main server that turns those learning events into stored records and metrics. I deployed the HTTPS API on AWS, streamed the events through Kafka and Spark, and verified that they reached MongoDB.

**Recovery example:** I replayed four missing Kafka events through Spark and verified the resulting 28 records in MongoDB.

## Architecture

```mermaid
flowchart LR
    App["iOS / Android<br/>On-device recognition"]
    subgraph Server["Main server · AWS EC2"]
        direction LR
        Proxy["Caddy"]
        API["FastAPI"]
        Kafka["Kafka"]
        Spark["Spark<br/>Structured Streaming"]
        Proxy --> API --> Kafka --> Spark
    end
    DB[("MongoDB<br/>Events and metrics")]
    App -->|HTTPS| Proxy
    Spark -->|AWS PrivateLink| DB
```

MongoDB ran in a separate AWS account managed by the database teammate. My scope covered the main server and its integration with the mobile clients and database.

## Run the local demo

The demo uses synthetic events to exercise the same ingestion and duplicate-handling path. It uses one Kafka partition and a local MongoDB instance. The architecture diagram above shows the original AWS deployment; the local demo runs the API, Kafka, Spark, and MongoDB without AWS, Caddy, or the mobile app.

With Docker running and the Compose plugin installed, run these commands from the repository root:

```sh
docker compose up --build -d --wait
docker compose exec -T api python verify.py
docker compose down
```

The first build downloads Kafka, MongoDB, and Spark dependencies. The API docs are at [localhost:18080/docs](http://127.0.0.1:18080/docs) while the stack is running. If port 18080 is in use, set `KSL_DEMO_PORT` to another port before starting the stack.

The verifier checks that the API rejects a missing key and a malformed batch count. It then sends a practice event, waits for it to reach MongoDB, and resends the same `event_id` ahead of a distinct follow-up. Kafka acknowledges both messages. The follow-up arrives at a later offset while the retry leaves exactly one MongoDB document with its original offset and payload. Each run generates fresh IDs, so you can run the verifier again without resetting the database.

```text
PASS: missing API key rejected; invalid batch rejected.
PASS: original at offset 0; follow-up at offset 2.
PASS: retry left one MongoDB document with the original offset and payload.
```

Offsets depend on previous demo runs. For troubleshooting, use `docker compose logs api stream`. To reset the local Kafka data, MongoDB data, and Spark checkpoint together, run `docker compose down --volumes`.

### Code to review

| File | What it shows |
| --- | --- |
| [`demo/learning_events.py`](demo/learning_events.py) and [`demo/kafka_delivery.py`](demo/kafka_delivery.py) | The P3 batch schema and Kafka publisher, reused in the local demo. |
| [`demo/api.py`](demo/api.py) | A local FastAPI entry point that returns HTTP 202 after Kafka acknowledges the batch. |
| [`demo/stream.py`](demo/stream.py) | Checkpointed Spark reads and insert-only MongoDB writes keyed by `event_id`, adapted from the P3 stream. |
| [`demo/verify.py`](demo/verify.py) | The end-to-end retry check with synthetic events. |

The demo covers idempotent event storage. The learning metrics and AWS recovery results below describe the original team deployment.

## What I built

- **AWS deployment.** Deployed Caddy, FastAPI, Kafka, and Spark with Docker Compose on Amazon EC2. After an EC2 stop/start changed the public address, I attached an Elastic IP and verified that an external HTTPS request reached FastAPI with certificate validation enabled. I configured container restart policies and coordinated the cross-account MongoDB connection with the database teammate.
- **Event ingestion.** Implemented API-key authentication and schema validation for a batch endpoint accepting up to 100 events per request. Published individual events to Kafka keyed by `user_id`, preserving the app's event ID and both event and receipt timestamps. The endpoint returned HTTP `202 Accepted` after Kafka acknowledged every event in the batch. MongoDB persistence happened asynchronously.
- **Streaming and replay.** Ran a continuous Spark Structured Streaming job with checkpoints. When a mobile retry produced a new Kafka offset for the same `event_id`, an insert-only MongoDB upsert kept the first record. I used app event timestamps to compute per-sign practice counts for the last completed minute and a rolling five-minute non-recognition rate. I documented how teammates could trace an event across the API, Kafka, and MongoDB during integration.

## How I verified it

| Scenario | Observed result |
| --- | --- |
| Live iPhone session | **57 events** at Kafka offsets `504–560` landed in MongoDB through the running Spark job. Event IDs, Kafka offsets, and JSON payloads matched. |
| Missing records | I isolated **4 missing events** at Kafka offsets `437–440` and replayed them with a separate Spark batch while keeping the live stream and its checkpoint in place. The final **28 records** matched, with the existing 24 preserved and no duplicates. |
| EC2 stop/start | I verified MongoDB connectivity over PrivateLink after restart and confirmed that **16 events** at Kafka offsets `561–576` were stored. |

## Trade-off

The demo deployment ran on a single EC2 instance. After each non-empty micro-batch, the stream job reread the topic's stored event history to recompute metrics. That made the aggregate easy to reconcile against the event records, and the work per batch grows with stored history. For a larger workload, I would update only the time windows affected by new or late events and verify that replay still produces the same counts.

## Original project records (Korean)

The links below are the original team materials. The verification table above gives the English summary of my server tests.

[Team repository](https://github.com/encore-ai-campus/mlo-02-p3-team2) · [Server deployment and recovery report](https://github.com/encore-ai-campus/mlo-02-p3-team2/blob/98de9883940b9f605fee0da169c54ff2a211ed83/server/aws-deployment-report.md) · [Project verification notes](https://github.com/encore-ai-campus/mlo-02-p3-team2/blob/98de9883940b9f605fee0da169c54ff2a211ed83/docs/verification.md)
