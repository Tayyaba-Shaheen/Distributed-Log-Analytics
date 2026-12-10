# Distributed Real-Time Log Analytics System

## Overview

A Python-based distributed log analytics system that collects, processes, and analyzes application events in real time using Apache Kafka.

The project simulates an online shopping application and processes events such as:

- User login

- Product searches

- User registration

- Order creation

- Successful and failed payments

- Application errors

## Architecture

The system consists of the following components:

- **Event Producer:** Generates realistic application events.

- **Apache Kafka:** Receives and distributes events through topics and partitions.

- **Processing Workers:** Consume, validate, enrich, and process events in parallel.

- **Aggregator:** Collects processed events and maintains real-time statistics.

- **Analytics Storage:** Stores processed events in JSONL format. PostgreSQL integration is planned.

- **Streamlit Dashboard:** Planned interface for displaying real-time analytics and system statistics.

## Technologies

- Python 3.12

- Apache Kafka 4.3.1

- Docker Desktop

- PostgreSQL (planned integration)

- Streamlit (planned dashboard)

- Tailscale (secure inter-machine connectivity)

- Git and GitHub

## System Architecture

The processing pipeline follows this structure:

```text

Event Producer

      |

      v

Apache Kafka

(application-logs)

      |

      v

Processing Workers

(Consumer Group)

      |

      +-------------------+

      |                   |

      v                   v

processed-events     failed-events

      |

      v

Aggregator

      |

      v

JSONL Storage

      |

      v

Analytics Dashboard

(Planned)

```

## Development and Deployment Architecture

Development and initial testing are performed on a Windows laptop.

The multi-machine deployment uses two physical Windows computers connected through Tailscale.

**Main Computer:**

- Apache Kafka broker

- Event producer

- Local processing workers

- Aggregator

- Project management and monitoring

**Remote Computer:**

- Remote Kafka-connected processing worker

- Independent event consumption and processing

The objective is to demonstrate distributed event processing across separate physical machines rather than relying only on multiple local processes.

## Reliability and Processing

- Kafka topics use partitions to support parallel consumption.

- Workers operate within Kafka consumer groups.

- Invalid events are routed to a separate `failed-events` topic.

- Workers publish processed messages before committing input offsets.

- Processing follows an at-least-once delivery approach.

- The aggregator commits consumed offsets after successful sink operations.

- Consumer-group status and partition lag can be monitored.

## Kafka Topics

| Topic | Partitions | Purpose |

|---|---:|---|

| `application-logs` | 4 | Incoming application events |

| `processed-events` | 4 | Successfully processed events |

| `failed-events` | 1 | Invalid or failed events |

| `worker-heartbeats` | 1 | Worker heartbeat messages |


## Project Status

- [x] Stage 1: Environment and project setup

- [x] Stage 2: Kafka broker, topics, and connectivity tests

- [x] Stage 3: Event schema and real-time event producer

- [x] Stage 4: Processing workers, event validation, and failure handling

- [x] Stage 5A: Multiple local workers and Kafka partition assignment

- [x] Stage 5B: Multi-machine worker deployment

- [x] Stage 6: Aggregator, live statistics, and JSONL sink

- [x] Stage 7A: PostgreSQL storage and database integration

- [x] Stage 7B: Worker heartbeat monitoring and health tracking

- [x] Stage 8A: Local process controller and lifecycle management

- [x] Stage 8B: Real-time analytics dashboard and monitoring interface

- [ ] Stage 9: Performance evaluation, experiments, and final documentation


---

## Stage 5B: Multi-Machine Worker Deployment

Successfully deployed and tested distributed Kafka consumers across two physical Windows laptops using Tailscale for secure network connectivity.

### Deployment Configuration

| Component | Configuration |

|---|---|

| Kafka broker | Main laptop |

| Kafka version | Apache Kafka 4.3.1 |

| Network connectivity | Tailscale |

| Physical machines | 2 |

| Main laptop workers | 2 |

| Remote laptop workers | 1 |

| Consumer group | `log-processing-group` |

| Input topic | `application-logs` |

| Number of partitions | 4 |

### Test Results

A test workload of 1,000 application events was generated at approximately 50 events per second.

| Metric | Result |

|---|---:|

| Events generated | 1,000 |

| Events delivered | 1,000 |

| Events processed | 1,000 |

| Delivery failures | 0 |

| Processing failures | 0 |

| Publish errors | 0 |

| Final consumer lag | 0 |

| Consumer group state | STABLE |

### Worker Distribution

| Worker | Machine | Events Processed |

|---|---|---:|

| worker-1 | Main laptop | 253 |

| worker-2 | Main laptop | 252 |

| remote-worker-1 | Remote laptop | 495 |

| **Total** | **2 laptops** | **1,000** |

### Kafka Partition Assignment

The final consumer-group assignment was:

- `remote-worker-1`: partitions 0 and 1

- `worker-1`: partition 2

- `worker-2`: partition 3

All four partitions were assigned without overlap.

The final consumer-group verification reported:

```text

Group log-processing-group | state STABLE | members 3 | total lag 0

remote-worker-1 partitions: 0, 1

worker-1       partitions: 2

worker-2       partitions: 3

lag per partition: 0:0  1:0  2:0  3:0

```

### Network and Reliability Notes

- Kafka's external listener was bound to the main laptop's Tailscale IP.

- Inter-machine traffic was protected by Tailscale's encrypted tunnel.

- Kafka used PLAINTEXT at the application protocol level.

- The deployment uses a single Kafka broker and does not provide broker high availability.

- The experiment demonstrates multi-machine event processing, not a controlled hardware performance comparison.

- The local workers used `cpu_work=2000`, while the remote worker used `cpu_work=0`; therefore, worker processing counts should not be interpreted as a hardware performance benchmark.

---

## Stage 7A: PostgreSQL Persistent Storage

Integrated PostgreSQL as a persistent storage backend for processed events and analytics data.

### Implementation

- Added PostgreSQL 17 as a Docker Compose service.
- Created database tables for processed events, worker statistics, and experiment results.
- Implemented a PostgreSQL sink using Psycopg connection pooling.
- Added batched database writes to improve storage efficiency.
- Implemented duplicate-event protection using event IDs and conflict handling.
- Added database error handling and retry support for transient failures.
- Preserved the existing JSONL and null sink options.

### Verification

- Verified PostgreSQL connectivity and database initialization.
- Tested successful event storage.
- Tested duplicate-event protection, including repeated events within a batch.
- Tested database error handling and sink reliability.

## Stage 7B: Worker Heartbeat Monitoring

Implemented worker health monitoring using Kafka heartbeats and PostgreSQL persistence.

### Architecture

1. Each processing worker publishes a heartbeat to the `worker-heartbeats` Kafka topic every five seconds.
2. Heartbeats contain worker identity, host information, process ID, assigned partitions, processing statistics, CPU usage, and memory usage.
3. An independent heartbeat collector consumes these messages.
4. The collector stores heartbeat history in PostgreSQL's `worker_stats` table.
5. Worker health is classified using heartbeat status and age.

### Worker Health States

| Status | Condition |
|---|---|
| Online | Recent heartbeat received within 15 seconds |
| Offline | Heartbeat missing or older than 15 seconds |
| Stopped | Worker publishes a graceful shutdown heartbeat |

### Reliability and Monitoring

- Added CPU and process memory monitoring using `psutil`.
- Tracked assigned Kafka partitions and processing statistics.
- Added validation for malformed heartbeat messages and invalid numeric values.
- Kept heartbeat collection independent of the main event-processing pipeline.
- Added automatic cleanup of heartbeat history older than 24 hours.
- Used Kafka auto-commit for heartbeat telemetry, keeping it separate from the main event pipeline's commit-after-write reliability mechanism.

### Verification

- Added automated tests for heartbeat generation, parsing, validation, storage, and worker status classification.
- Verified live heartbeat delivery through Kafka.
- Confirmed heartbeat records were stored in PostgreSQL.
- Verified CPU, memory, and partition information in stored records.
- Confirmed graceful worker shutdown updates its status to `stopped`.
- Full project test suite: 120 passed.

## Stage 8A: Local Process Controller

Implemented a centralized command-line controller for managing local pipeline processes.

### Implementation

- Added process lifecycle management for Kafka workers, the event generator, the aggregator, and the heartbeat collector.
- Implemented commands to start, stop, inspect, and scale local workers.
- Added configurable worker count, batch size, and CPU workload parameters.
- Implemented process tracking using PID, process creation time, and command-line verification.
- Added process state monitoring, including running, exited, and finished states.
- Stored process registry information and application logs under the runtime directory.
- Added graceful process termination with a force-termination fallback.
- Restricted process execution to predefined application commands rather than arbitrary shell commands.
- Added safeguards and limits for managed workloads.

### Verification

- Added 15 automated controller tests.
- Verified process startup and status reporting.
- Successfully scaled workers from one to four and back to one.
- Confirmed Kafka partition reassignment and stable consumer-group membership during scaling.
- Verified unexpected worker termination detection.
- Confirmed stale heartbeat detection and worker recovery.
- Verified graceful shutdown of all managed processes.
- Confirmed that no managed Python processes remained after shutdown.
- Full project test suite: 135 passed.

### Scope

The controller manages processes on the local machine. Workers running on other machines are monitored through the heartbeat system; remote process control is not implemented.

## Stage 8B: Real-Time Analytics Dashboard

Implemented a Streamlit-based monitoring dashboard for the distributed log analytics pipeline.

### Implementation

- Added a browser-based dashboard with configurable automatic refresh.
- Integrated Kafka monitoring, including broker connectivity, topic offsets, and consumer-group lag.
- Integrated PostgreSQL monitoring for stored event counts and processing statistics.
- Added system overview metrics for generated, processed, and failed events.
- Added event throughput and event-type distribution visualizations.
- Added worker monitoring using heartbeat records, including worker status, host, partitions, processing statistics, CPU, and memory.
- Added local machine CPU and memory monitoring.
- Implemented isolated error reporting for Kafka, PostgreSQL, and system monitoring.
- Added read-only database connections for dashboard monitoring.
- Added a database index to support recent-event queries.

### Verification

- Added 16 automated dashboard data-layer tests.
- Confirmed successful dashboard startup and rendering.
- Verified Kafka and PostgreSQL connectivity through the dashboard.
- Confirmed worker heartbeat information appears in the dashboard.
- Verified zero consumer-group lag during the live test.
- Ran a 100-event producer test with 7 invalid events.
- Confirmed 93 valid events were processed and persisted in PostgreSQL.
- Full project test suite: 151 passed.

## Current Limitations

- The system currently uses a single Kafka broker and does not provide broker high availability.
- Controlled performance benchmarking across different machines is pending.
- Multi-broker fault tolerance and automatic broker recovery are not implemented.


## Future Work

- Conduct controlled performance experiments under different workloads.
- Evaluate system throughput, processing latency, resource utilization, and scalability.
- Document deployment, configuration, and operational procedures.
- Explore multi-broker Kafka deployment and fault-tolerance mechanisms.

## Project Objective

The primary objective is to design and implement a distributed real-time event processing system using Apache Kafka. The system demonstrates message streaming, partition-based parallelism, consumer-group coordination, multi-machine worker deployment, event validation, failure handling, persistent PostgreSQL storage, worker health monitoring, and real-time aggregation.
