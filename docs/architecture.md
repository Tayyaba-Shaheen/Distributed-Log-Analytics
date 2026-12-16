# Distributed Log Analytics — Architecture

## 1. System Overview

The Distributed Log Analytics system is a Python-based real-time event-processing pipeline built using Apache Kafka and PostgreSQL.

It generates application events, distributes them across independent worker processes, validates and processes incoming messages, and stores processed results for analytics and monitoring.

The system supports both local parallel processing and multi-machine worker deployment through Tailscale.

## 2. Architecture Diagram

```mermaid
flowchart LR
    subgraph MAIN["Main Laptop"]
        GEN["Log Generator"]
        K["Apache Kafka (KRaft)"]
        WL["Local Worker Processes"]
        AGG["Aggregator"]
        HB["Heartbeat Collector"]
        DB[("PostgreSQL")]
        DASH["Streamlit Dashboard"]
        CTRL["Process Controller"]
    end

    subgraph REMOTE["Second Laptop"]
        RW["Remote Worker Processes"]
    end

    GEN -->|"Application events"| K
    K -->|"application-logs"| WL
    K -->|"application-logs via Tailscale"| RW
    WL -->|"Processed / Failed events"| K
    RW -->|"Processed / Failed events"| K
    K -->|"processed-events"| AGG
    K -->|"worker-heartbeats"| HB
    AGG --> DB
    HB --> DB
    DB --> DASH
    CTRL -.->|"Process management"| GEN
    CTRL -.->|"Process management"| WL
    CTRL -.->|"Process management"| AGG
```

## 3. System Components

| Component | Deployment | Responsibility |
|---|---|---|
| Log Generator | Main laptop | Generates application and e-commerce events and publishes them to Kafka. |
| Apache Kafka | Main laptop | Receives, partitions, and distributes events between consumers. |
| Worker Processes | Main and remote laptops | Validate, enrich, and process incoming events. |
| Aggregator | Main laptop | Consumes processed events and persists them to PostgreSQL. |
| Heartbeat Collector | Main laptop | Monitors worker activity and records heartbeat information. |
| PostgreSQL | Main laptop | Stores processed events, worker statistics, and experiment results. |
| Streamlit Dashboard | Main laptop | Displays system status, worker information, and analytics. |
| Process Controller | Main laptop | Manages local project processes and reports their status. |

## 4. Kafka Topics

The system uses four Kafka topics:

| Topic | Partitions | Purpose |
|---|---:|---|
| application-logs | 4 | Receives original application events. |
| processed-events | 4 | Stores successfully processed events. |
| failed-events | 1 | Stores rejected events and failure information. |
| worker-heartbeats | 1 | Receives worker heartbeat messages. |

The application and processed topics use four partitions to support parallel consumption.

Within a consumer group, each partition is assigned to only one active consumer at a time. Therefore, the four application partitions limit useful worker concurrency to four consumers in the same group.

## 5. Event Processing Workflow

1. The log generator creates an event.
2. The event is published to the `application-logs` topic using `user_id` as the message key.
3. Kafka distributes partitions among available worker processes.
4. Workers validate and process incoming events.
5. Valid events are published to `processed-events`.
6. Invalid events are published to `failed-events`.
7. Workers commit their consumed offsets after the corresponding output messages are acknowledged.
8. The aggregator consumes processed events and stores them in PostgreSQL.
9. The aggregator commits Kafka offsets after the database transaction succeeds.
10. The dashboard reads stored information and presents analytics and operational status.

## 6. Database Design

PostgreSQL contains the following main tables:

| Table | Purpose |
|---|---|
| processed_events | Stores successfully processed events. |
| worker_stats | Stores worker performance and heartbeat statistics. |
| experiment_results | Stores benchmark and scaling experiment results. |

The `processed_events` table uses `event_id` as a unique identifier. Duplicate database inserts are handled using conflict protection.

## 7. Delivery Guarantee

The pipeline uses an at-least-once processing approach.

Workers publish their output before committing the corresponding Kafka offsets. If a worker stops before committing, Kafka can deliver the messages again.

The aggregator also commits its consumed offsets only after the database transaction succeeds.

The unique event identifier and database conflict handling prevent repeated database inserts from creating duplicate event rows.

The system does not claim end-to-end exactly-once processing.

## 8. Failure Handling

| Failure | Expected behaviour |
|---|---|
| Worker stops unexpectedly | Kafka can reassign its partitions to surviving consumers. |
| PostgreSQL becomes unavailable | The aggregator cannot commit affected messages until the database transaction succeeds. Transient database errors are handled through retry logic; persistent failures require recovery. |
| Invalid event received | The worker routes the event to the failed-events topic. |
| Kafka broker stops | Producers and consumers cannot continue until the broker recovers. |
| Main laptop stops | The complete system becomes unavailable because the main laptop hosts the central services. |
| Remote worker loses connectivity | The remote worker cannot communicate with Kafka until connectivity is restored. |

## 9. Network and Security Design

The main laptop hosts Kafka and PostgreSQL.

The local Kafka listener is restricted to the loopback interface. The external Kafka listener uses the main laptop's Tailscale address for remote workers.

PostgreSQL is published on the local loopback interface rather than being exposed to the remote worker laptop.

Remote workers communicate with Kafka over the Tailscale network. They do not require direct PostgreSQL access.

Kafka traffic currently relies on network isolation and Tailscale connectivity rather than Kafka-level authentication and TLS. A production deployment would require additional authentication, authorization, and transport encryption controls.

The Streamlit dashboard is intended to run locally.

## 10. Local Parallelism and Distributed Processing

The project demonstrates two different execution environments:

**Local parallel processing**

Multiple worker processes run on the same laptop. They share its CPU, memory, and storage resources.

**Multi-machine distributed processing**

Worker processes run on a second physical laptop and communicate with the central Kafka broker over Tailscale.

These configurations are evaluated separately because they use different hardware and network conditions.

## 11. Current System Limitations

- The architecture uses a single Kafka broker and therefore does not provide broker-level high availability.
- The main laptop is a single point of failure.
- Performance depends on available CPU, memory, disk, and network resources.
- Remote worker performance depends on Tailscale connectivity and network conditions.
- The system provides at-least-once processing rather than end-to-end exactly-once guarantees.
- Benchmark results are specific to the hardware and test configuration used.