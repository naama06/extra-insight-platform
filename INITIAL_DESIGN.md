# ExtraInsight -- Platform Team Initial Design

## 1. Mission

The Platform team's mission is to provide a reliable communication layer
that allows all ExtraInsight services to exchange pipeline data
asynchronously and operate independently without blocking one another.

The Platform team does not analyze sales, calculate forecasts, or detect
anomalies. Instead, it provides the infrastructure and communication
rules that connect the different services.

Our approach is event-driven: when a service finishes a task, it
publishes an event to Kafka. Services that need that result consume the
event independently.

For example, when Forge finishes cleaning sales data, it publishes a
`sales.cleaned` event. Predict, Context, Link, or any other interested
service can consume that event without Forge calling them directly.

### Architecture Constraints

To preserve independence between services:

-   Pipeline business data must be exchanged through Kafka events.
-   Services should not directly call one another through REST/HTTP to
    transfer pipeline business data.
-   Direct HTTP calls are allowed only for operational purposes such as
    health checks, diagnostics, or admin APIs.
-   A producer must be able to finish its own work even if downstream
    consumers are slow, unavailable, or temporarily failing.
-   Each logical service will use its own Kafka consumer group.

These constraints prevent a failure in one service from directly
blocking other pipeline services.

------------------------------------------------------------------------

## 2. Input

The Platform receives events published by the different ExtraInsight
services.

All events will follow a common envelope structure. Event-specific
schemas will define the required fields and data types for each event
type.

Example:

``` json
{
  "event_id": "evt-001",
  "event_type": "sales.cleaned",
  "source": "forge",
  "timestamp": "2026-08-16T10:30:00Z",
  "branch_id": "branch_12",
  "product_id": "product_45",
  "data": {
    "units_sold": 50
  }
}
```

Common fields include:

-   `event_id` -- unique event identifier
-   `event_type` -- what happened
-   `source` -- which service created the event
-   `timestamp` -- when the event was created
-   `branch_id` / `product_id` -- when relevant
-   `data` -- event-specific information

### JSON Schema Validation

The first version will validate event structure and data types using
JSON Schema.

For example, the common contract can require `event_id`, `event_type`,
and `source` to be strings, `timestamp` to use a date-time format, and
`data` to be an object.

Event-specific schemas can add additional rules. For example,
`sales.cleaned` can require `units_sold` to be a number.

Invalid events should not be processed as normal valid pipeline events.

------------------------------------------------------------------------

## 3. Output

Platform does not produce a business result of its own. Its output is
the reliable availability of validated events in Kafka so that
interested services can consume them.

For example, after Predict calculates a forecast, it may publish:

``` json
{
  "event_id": "evt-002",
  "event_type": "forecast.created",
  "source": "predict",
  "timestamp": "2026-08-16T10:31:10Z",
  "branch_id": "branch_12",
  "product_id": "product_45",
  "data": {
    "actual_sales": 50,
    "expected_sales": 110,
    "confidence": 0.91
  }
}
```

Other services that need forecast information can consume this event
independently.

------------------------------------------------------------------------

## 4. First Solution

The first working version will use **Apache Kafka** as the communication
platform.

We will:

-   Run Kafka.
-   Define a small set of agreed topics.
-   Define a common JSON event envelope and JSON Schemas for validation.
-   Create producers that publish events.
-   Create consumers that read events.
-   Give each logical service its own consumer group.
-   Add basic fault handling with retries and dead-letter topics.

Possible initial topics:

``` text
sales.cleaned
forecast.created
context.updated
similarity.created
anomaly.detected
explanation.created
```

### Consumer Groups

Each logical service will use a separate Kafka consumer group:

``` text
                    Topic: sales.cleaned
                           |
              +------------+------------+
              |            |            |
              v            v            v
         Predict Group Context Group  Link Group
```

Because these are different consumer groups, Predict, Context, and Link
can each receive the same event independently.

If we later run multiple instances of Predict, those instances can
belong to the same Predict consumer group, allowing Kafka to distribute
work between them.

### Basic Fault Handling

The first version will include a simple fault-handling strategy:

-   A consumer retries failed processing a limited number of times.
-   If processing continues to fail, the event is moved to a dead-letter
    topic (DLQ) for later investigation.
-   Consumers mark an event as successfully processed only after
    processing succeeds.
-   `event_id` supports identifying events and handling
    duplicates/idempotency.

``` text
Kafka Topic
    |
    v
Consumer
    |
    +--> Success --> continue
    |
    +--> Failure --> Retry
                       |
                       +--> still fails --> Dead Letter Topic
```

Forge can publish its result without directly calling Predict, Context,
or Link. If one of those services is temporarily unavailable or slow,
Forge can still complete its own job.

------------------------------------------------------------------------

## 5. Advanced Solution

After the first version is working, we can improve it with:

-   **Schema Registry** -- centrally manage and version event schemas.
-   **Avro or Protobuf** -- possible alternatives to JSON for stronger
    contracts and more efficient serialization.
-   **Advanced retry policies** -- configurable retry counts and backoff
    strategies.
-   **Stronger idempotency mechanisms** -- prevent duplicate business
    operations when events are processed more than once.
-   **Docker** -- run services in consistent, independent containers.
-   **Observability** -- monitor service health, Kafka status, consumer
    lag, failed messages, and processing time using tools such as
    OpenTelemetry, Prometheus, or Grafana.
-   **Kubernetes** -- possible later option for deployment, recovery,
    and scaling if required.

------------------------------------------------------------------------

## 6. Flow Diagram

``` text
                    Raw Sales Data
                          |
                          v
                       Forge
                          |
                          | publish: sales.cleaned
                          v
                        Kafka
                     /    |    \
                    v     v     v
                Predict Context Link
                 Group   Group  Group
                    \      |      /
                     \     |     /
                       Kafka
                         |
                         v
                      Anomaly
                       Group
                         |
                         | publish: anomaly.detected
                         v
                       Kafka
                         |
                         v
                      Explain
                       Group
                         |
                         | publish: explanation.created
                         v
                       Kafka
                         |
                         v
                      Product
                       Group
```

This is an initial simplified flow. The exact event dependencies between
teams will be agreed with the other teams.

The important Platform principle is that pipeline business data moves
through Kafka events rather than direct synchronous service-to-service
calls.

------------------------------------------------------------------------

## 7. Dependencies

We need to coordinate with the other teams on the event contracts.

For each event, we need to agree on:

-   Who produces it?
-   Who consumes it?
-   What topic should contain it?
-   What fields are required?
-   What data types are expected?
-   What consumer group name will each logical service use?

Platform will define and maintain the common event rules and JSON Schema
validation.

We do **not** need to wait for the other teams to finish their services.
We can mock them with simple producers and consumers.

For example:

-   A mock Forge producer can publish a valid `sales.cleaned` event.
-   A mock Predict consumer can consume and print it.
-   We can publish an invalid event to verify that schema validation
    rejects it.
-   We can intentionally make a consumer fail to test retry and DLQ
    behavior.

The Platform work will be maintained in a shared GitHub repository
instead of being passed between team members as individual files.

Suggested repository structure:

``` text
platform/
├── INITIAL_DESIGN.md
├── producer.py
├── consumer.py
├── schemas/
│   └── sales_cleaned.schema.json
└── README.md
```

The repository will provide one shared source of truth and will also
contain the runnable proof-of-concept.

------------------------------------------------------------------------

## 8. Open Questions

1.  **How should Kafka topics be organized?**\
    Should each major event type have its own topic, or should some
    closely related events share a topic?

2.  **What retry policy should we use in the first version?**\
    We plan to support retries and a dead-letter topic, but we still
    need to decide the retry count and whether retries should use a
    delay/backoff.

3.  **How strict should event-specific schemas be?**\
    We will validate JSON types and required fields, but we need to
    coordinate which fields are mandatory for each event type and how
    schema changes should be handled.

------------------------------------------------------------------------

## 9. Small Proof of Concept

The proof-of-concept is a **minimal working example** that proves the
basic Platform idea before building the full system.

Its goal is to prove only this:

> A producer can publish an event to Kafka, and a consumer in another
> service can receive it without a direct call between the two services.

The POC will contain two very small Python files.

### `producer.py`

``` python
import json
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

event = {
    "event_id": "evt-001",
    "event_type": "sales.cleaned",
    "source": "forge",
    "data": {
        "units_sold": 50
    }
}

producer.send("sales.cleaned", event)
producer.flush()

print("Event sent")
```

### `consumer.py`

``` python
import json
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "sales.cleaned",
    bootstrap_servers="localhost:9092",
    group_id="predict",
    auto_offset_reset="earliest",
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)

print("Waiting for event...")

for message in consumer:
    print("Received:", message.value)
    break
```

With Kafka running locally:

1.  `producer.py` sends one event to the `sales.cleaned` topic.
2.  Kafka stores the event.
3.  `consumer.py`, which represents Predict, reads the event as a member
    of the `predict` consumer group.
4.  There is no direct call from the producer to the consumer.

Expected result:

``` text
Event sent
```

and on the consumer side:

``` text
Received: {'event_id': 'evt-001', 'event_type': 'sales.cleaned', ...}
```

This is intentionally a very small first POC. JSON Schema validation,
retries, and DLQ behavior are part of the first Platform design, but
they can be added incrementally after the basic Kafka
producer-to-consumer flow is proven.
