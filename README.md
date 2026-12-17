# Distributed Real-Time Log Analytics System

A Python-based distributed log analytics system built with Apache Kafka, PostgreSQL, and Streamlit. The project demonstrates real-time event processing, parallel worker execution, fault tolerance, database storage, performance monitoring, and multi-machine deployment.

## 1. Project Overview

The system generates application events, sends them to Apache Kafka, and processes them through multiple independent consumer workers.

Processed events are collected by an aggregator and stored in PostgreSQL. A Streamlit dashboard provides visibility into system activity and analytics.

The project also includes performance benchmarking, fault-tolerance experiments, failed-event replay, and a separate multithreaded access-log analyzer.

## 2. System Architecture

```text
              Event Producer
                    |
                    v
              Apache Kafka
           application-logs
                    |
          +---------+---------+
          |         |         |
          v         v         v
       Worker 1  Worker 2  Remote Worker
          |         |         |
          +---------+---------+
                    |
           +--------+--------+
           |                 |
           v                 v
     processed-events   failed-events
           |                 |
           v                 v
       Aggregator       Replay Tool
           |
           v
       PostgreSQL
           |
           v
     Streamlit Dashboard
```

Additional components include worker heartbeat monitoring, process management, Kafka consumer-group monitoring, and performance benchmarking.

## 3. Key Features

- **Real-Time Event Production:** Generates application events at configurable rates and volumes.
- **Kafka-Based Messaging:** Uses Apache Kafka with four partitions for the main application event topic.
- **Parallel Processing:** Multiple consumer worker processes handle events independently.
- **Multi-Machine Deployment:** Supports workers running on separate physical laptops through Tailscale networking.
- **Event Validation:** Separates successfully processed events from invalid or failed events.
- **PostgreSQL Storage:** Stores processed events, worker statistics, and experiment results.
- **Duplicate Protection:** Uses unique event identifiers and database conflict handling to prevent duplicate records.
- **Fault Tolerance:** Includes failure experiments, recovery verification, and failed-event replay.
- **Monitoring:** Collects worker heartbeats and monitors consumer-group status.
- **Process Management:** Includes a local process controller for managing system components.
- **Analytics Dashboard:** Provides a Streamlit interface for viewing analytics.
- **Performance Benchmarking:** Measures throughput, execution time, speedup, and parallel efficiency across worker configurations.
- **Thread Concurrency Analysis:** Includes a separate multithreaded access-log analyzer and race-condition demonstration.

## 4. Technologies Used

| Technology | Purpose |
|---|---|
| Python | Main programming language |
| Apache Kafka 4.3.1 | Distributed event messaging |
| PostgreSQL 17 | Persistent data storage |
| Streamlit | Analytics dashboard |
| Docker | Container management |
| Tailscale | Secure multi-machine networking |
| confluent-kafka | Kafka integration |
| psycopg | PostgreSQL connectivity |
| psutil | System and process monitoring |
| pytest | Automated testing |
| PowerShell | Windows deployment and management |

## 5. Kafka Topics

| Topic | Partitions | Purpose |
|---|---:|---|
| application-logs | 4 | Incoming application events |
| processed-events | 4 | Successfully processed events |
| failed-events | 1 | Invalid or failed events |
| worker-heartbeats | 1 | Worker health information |

The main consumer group is `log-processing-group`.

With four partitions, a maximum of four consumers can actively own partitions in this consumer group at one time.

## 6. Database Design

The PostgreSQL database is named `log_analytics`.

It includes three main tables:

| Table | Purpose |
|---|---|
| processed_events | Stores processed event records |
| worker_stats | Stores worker-related statistics |
| experiment_results | Stores performance experiment results |

The aggregator supports JSONL, PostgreSQL, and no-storage sink modes.

## 7. Distributed Deployment

The system supports deployment across two physical Windows laptops.

The main laptop hosts Kafka, PostgreSQL, the aggregator, monitoring components, and the dashboard. Additional worker processes can run on a second laptop.

Tailscale provides network connectivity between the machines, allowing remote workers to connect to the Kafka broker.

See [Multi-Laptop Deployment Guide](docs/multi-laptop.md).

## 8. Fault Tolerance and Recovery

The project includes experiments for examining system behavior under different failure conditions.

Implemented capabilities include:

- Failed-event identification and storage.
- Worker failure and recovery testing.
- Event replay through a dedicated replay utility.
- Replay tracking to prevent repeated delivery of already replayed records.
- Database duplicate protection.
- Recovery and experiment verification.

See the project documentation and demo guide for the available experiments.

## 9. Performance Benchmarking

A worker-scaling experiment was conducted using 10,000 events per run, with three repetitions for each worker configuration.

This produced 12 benchmark runs.

### Average results

| Workers | Avg. Wall Time (s) | Avg. Throughput (events/s) | Speedup | Efficiency |
|---:|---:|---:|---:|---:|
| 1 | 14.383 | 662.86 | 1.00x | 100% |
| 2 | 11.607 | 821.58 | 1.24x | 62.0% |
| 3 | 10.300 | 923.54 | 1.39x | 46.5% |
| 4 | 8.085 | 1176.56 | 1.77x | 44.4% |

The four-worker configuration achieved the highest average wall-clock throughput, approximately 77.4% higher than the one-worker configuration.

The experiment also demonstrates that adding workers does not produce perfectly linear speedup. Coordination overhead and shared system resources affect parallel efficiency.

Detailed results, CSV files, JSON data, and graphs are available in [Benchmark Results](docs/benchmark-results.md) and the [Benchmark Evidence Folder](docs/benchmark/).

## 10. Multithreaded Access-Log Analyzer

The project also contains a separate concurrency-focused access-log analyzer.

It compares:

- Serial processing.
- Multithreaded processing with private counters.
- Multithreaded processing with shared counters and synchronization.

The analyzer demonstrates concurrency behavior, shared-state synchronization, and race-condition prevention.

See [Thread Analyzer Documentation](docs/PROJECT6_THREAD_ANALYZER.md).

## 11. Project Documentation

| Document | Description |
|---|---|
| [Architecture](docs/architecture.md) | System architecture and component relationships |
| [Multi-Laptop Guide](docs/multi-laptop.md) | Distributed deployment instructions |
| [Demo Guide](docs/demo.md) | Demonstration workflow and commands |
| [Benchmark Results](docs/benchmark-results.md) | Benchmark methodology and analysis |
| [Thread Analyzer](docs/PROJECT6_THREAD_ANALYZER.md) | Multithreaded analyzer documentation |

## 12. Requirements

- Windows 11 or a compatible operating system.
- Python 3.12 recommended for the current project environment.
- Docker Desktop with WSL2 support.
- Apache Kafka through the provided Docker configuration.
- PostgreSQL through the provided Docker configuration.
- Tailscale for multi-machine deployment.
- Python virtual environment.

## 13. Setup

### Prerequisites

- Windows 11 or a compatible operating system.
- Python 3.12.
- Docker Desktop with WSL2.
- Tailscale (required for multi-machine deployment).

### 1. Clone the repository

```powershell
git clone https://github.com/Tayyaba-Shaheen/Distributed-Log-Analytics.git
cd Distributed-Log-Analytics
```

### 2. Create a virtual environment

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```powershell
pip install -r requirements.txt
```

### 4. Configure environment variables

```powershell
Copy-Item .env.example .env
```

Edit `.env` and configure:

- `KAFKA_TAILSCALE_IP`: Your main laptop's Tailscale IP address.
- `POSTGRES_PASSWORD`: A strong PostgreSQL password.

Keep `.env` private. Never commit it to Git.

### 5. Start infrastructure services

```powershell
docker compose up -d
docker compose ps
```

Verify that Kafka and PostgreSQL report healthy status.

### 6. Initialize Kafka topics and database

```powershell
python -m scripts.create_topics
python -m scripts.init_db
```

### 7. Start the application

Follow the [Demonstration Guide](docs/demo.md) for commands to start the heartbeat collector, aggregator, workers, event generator, and dashboard.

For remote workers, configure Tailscale connectivity using the [Multi-Laptop Deployment Guide](docs/multi-laptop.md).

## 14. Testing

The project uses pytest for automated testing.

The latest recorded full test-suite result was:

**211 passed, 2 skipped**

The two skipped tests were Kafka integration tests because the broker was not running or detected during that full-suite execution.

Individual integration checks were also performed separately. Test results depend on the availability of the required services.

## 15. Project Status

The core distributed processing system, database integration, dashboard, multi-machine deployment, fault-tolerance utilities, thread analyzer, and worker-scaling benchmark have been implemented.

The benchmark evidence and supporting documentation are maintained in the repository.

## 16. Repository

GitHub: [Tayyaba-Shaheen/Distributed-Log-Analytics](https://github.com/Tayyaba-Shaheen/Distributed-Log-Analytics)