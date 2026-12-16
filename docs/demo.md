# Distributed Log Analytics - 15-Minute Demonstration

## 1. Demonstration Objective

This demonstration presents the distributed log analytics pipeline, including event generation, Kafka-based parallel processing, database storage, worker monitoring, fault handling, and multi-machine deployment.

## 2. Preparation

Complete these steps approximately 30 minutes before the demonstration:

- Connect both laptops to Tailscale.
- Connect the laptops to the same available network.
- Connect the main laptop to its charger.
- Close unnecessary applications.
- Start Docker Desktop.
- Start the project services:

```powershell
docker compose up -d
docker compose ps
```

Verify that Kafka and PostgreSQL are healthy.

Stop any old project processes:

```powershell
python -m management.controller stop-all
```

Open PowerShell terminals in the project directory with the virtual environment activated.

Optionally start the dashboard:

```powershell
streamlit run dashboard/app.py
```

Open the local dashboard at:

`http://localhost:8501`

## 3. Demonstration Schedule

| Time | Section | Demonstration |
|---|---|---|
| 0:00-1:30 | Introduction | Explain the problem and project objectives. |
| 1:30-3:00 | Architecture | Present the architecture diagram and explain the main components. |
| 3:00-4:30 | Pipeline startup | Start the collector, aggregator, and workers. |
| 4:30-6:00 | Event processing | Generate events and observe processing activity. |
| 6:00-7:30 | Worker scaling | Demonstrate partition assignment and additional workers. |
| 7:30-9:00 | Multi-machine processing | Start a worker on the second laptop. |
| 9:00-11:00 | Failure handling | Demonstrate worker failure and partition reassignment. |
| 11:00-12:30 | Database verification | Verify stored events and duplicate protection. |
| 12:30-14:00 | Performance evaluation | Present benchmark and thread experiment results. |
| 14:00-15:00 | Limitations | Explain architecture limitations and conclude. |

## 4. Start the Pipeline

Start the heartbeat collector:

```powershell
python -m management.controller start collector
```

Start the aggregator:

```powershell
python -m management.controller start aggregator
```

Start two local workers:

```powershell
python -m management.controller start-workers 2 --cpu-work 2000
```

Use the dashboard and process status commands to verify that the processes are running.

## 5. Demonstrate Event Generation

Generate a sample workload:

```powershell
python -m management.controller start-generator --rate 200 --count 5000 --invalid-ratio 0.05
```

Observe the dashboard for event-processing activity, worker status, and analytics.

Check consumer group membership:

```powershell
python -m scripts.group_status
```

Explain how Kafka distributes partitions between active consumers.

## 6. Demonstrate Worker Scaling

Increase the number of local workers to four using the dashboard's worker controls or the project's supported controller command.

Run:

```powershell
python -m scripts.group_status
```

Explain that the four application partitions allow up to four active consumers in the same consumer group.

An additional consumer beyond the available partitions cannot receive an active partition assignment.

## 7. Demonstrate Multi-Machine Processing

On the second laptop, activate the project virtual environment and start a remote worker:

```powershell
python -m worker.log_worker --worker-id laptop2-worker-1 --cpu-work 2000
```

On the main laptop, inspect the consumer group:

```powershell
python -m scripts.group_status --watch 2
```

Show the remote worker's membership and partition assignment.

Explain that the worker communicates with the main laptop's Kafka broker over Tailscale.

## 8. Demonstrate Worker Failure

Start a suitable workload and identify a worker process using the project's process controller.

Use the controller's status and logging commands to inspect the worker.

For a controlled failure test, stop a selected worker process using the appropriate process ID and termination command.

Observe the dashboard and Kafka consumer group.

Explain how Kafka can reassign the failed worker's partitions to surviving consumers.

Do not perform this test during the final presentation unless the other workers and services are healthy.

## 9. Verify Database Storage

Run:

```powershell
docker exec postgres psql -U log_admin -d log_analytics -c "SELECT count(*) AS rows, count(DISTINCT event_id) AS distinct_ids FROM processed_events;"
```

Explain that the unique event identifier and conflict handling protect the database from duplicate rows.

The number of processed database rows does not represent all generated events because invalid events are routed separately.

## 10. Demonstrate Threading and Synchronization

Run the race-condition demonstration:

```powershell
python -m analyzer.race_demo
```

Then run the pipeline experiment using the project's available input file:

```powershell
python -m analyzer.pipeline runtime/weblogs/access.log --producers 2 --consumers 4 --verify
```

If supported by the implementation, compare the shared-resource mode:

```powershell
python -m analyzer.pipeline runtime/weblogs/access.log --producers 2 --consumers 4 --mode shared --verify
```

Explain the role of locks, producer-consumer queues, and synchronization.

## 11. Present Performance Results

Present the benchmark results and graphs from the verified benchmark output directory.

Discuss:

- Throughput.
- Processing time.
- Worker scaling.
- Speedup and parallel efficiency.
- CPU and memory usage.
- Hardware and workload limitations.

Clearly distinguish preliminary results from repeated benchmark results.

## 12. Limitations and Conclusion

Explain the following limitations:

- The deployment uses one Kafka broker.
- The main laptop is a central point of failure.
- Processing performance depends on available hardware resources.
- Network quality affects remote worker performance.
- The processing guarantee is at-least-once, not end-to-end exactly-once.

Conclude by summarizing the project's implementation of real-time event processing, Kafka-based parallelism, database persistence, monitoring, and multi-machine worker execution.

## 13. Recovery Checklist

| Problem | Recommended action |
|---|---|
| Kafka is unhealthy | Check Docker logs and container health before restarting services. |
| PostgreSQL is unavailable | Verify container status and database connectivity. |
| Dashboard shows no workers | Check the heartbeat collector and worker processes. |
| Remote laptop cannot connect | Continue with local workers and present recorded multi-machine evidence. |
| A demonstration command fails | Use the controller logs and previously captured test evidence. |

## 14. Shutdown

Stop project processes:

```powershell
python -m management.controller stop-all
```

Stop Docker services:

```powershell
docker compose stop
```