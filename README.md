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

- \[x] Stage 1: Environment and project setup

- \[x] Stage 2: Kafka broker, topics, and connectivity tests

- \[x] Stage 3: Event schema and real-time event producer

- \[x] Stage 4: Processing workers, event validation, and failure handling

- \[x] Stage 5A: Multiple local workers and Kafka partition assignment

- \[x] Stage 5B: Multi-machine worker deployment

- \[x] Stage 6: Aggregator, live statistics, and JSONL sink

- \[ ] Stage 7: Real-time analytics dashboard

- \[ ] Stage 8: Performance evaluation and documentation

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

## Current Limitations

- The system currently uses a single Kafka broker.

- PostgreSQL integration has not yet been implemented.

- The real-time analytics dashboard is pending.

- Performance benchmarking across different machines is pending.

- High availability and multi-broker fault tolerance are not implemented.

## Future Work

- Integrate PostgreSQL for persistent analytics storage.

- Develop a real-time Streamlit analytics dashboard.

- Conduct controlled performance experiments.

- Evaluate throughput, processing latency, and scalability.

- Document deployment and operational procedures.

## Project Objective

The primary objective is to design and implement a distributed real-time event processing system that demonstrates Kafka-based message streaming, partition-based parallelism, consumer-group coordination, multi-machine worker deployment, event processing, and real-time aggregation.
