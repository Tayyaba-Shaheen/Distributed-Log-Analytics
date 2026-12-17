# Benchmark Results: Kafka Worker Process Scaling



## 1. Objective



Evaluate how increasing the number of Kafka log-processing worker processes affects system throughput, execution time, and parallel efficiency.



The experiment compares configurations with one, two, three, and four worker processes. Each configuration was tested three times using the same workload size.



## 2. Test Environment



| Component | Configuration |

|---|---|

| Operating system | Windows 11 Pro Education |

| Processor | AMD Ryzen 5 7430U |

| Reported logical CPU count | 12 |

| Installed RAM | Approximately 7.4 GB |

| Python | 3.12.10 |

| Kafka | Apache Kafka 4.3.1 |

| PostgreSQL | PostgreSQL 17.10 |



All experiments were conducted on the main development laptop. Results represent this particular environment and should not be generalized to other hardware.



## 3. Workload Configuration



| Parameter | Value |

|---|---:|

| Events generated per run | 10,000 |

| Repetitions per configuration | 3 |

| Total benchmark runs | 12 |

| Warm-up events | 500 |

| CPU work | 2,000 |

| Invalid-event ratio | Approximately 5% |

| Producer rate | Unlimited |

| Worker configurations | 1, 2, 3, 4 |



Runs were performed in an interleaved order to reduce the effect of testing all configurations in separate consecutive blocks.



## 4. Event Accounting



All 12 runs delivered 10,000 events to Kafka.



| Metric | Run 1 | Run 2 | Run 3 |

|---|---:|---:|---:|

| Events generated | 10,000 | 10,000 | 10,000 |

| Events delivered | 10,000 | 10,000 | 10,000 |

| Valid events processed | 9,504 | 9,510 | 9,521 |

| Invalid events | 496 | 490 | 479 |

| Undelivered events | 0 | 0 | 0 |



Each run accounted for all generated events. Invalid events were intentionally generated test inputs, not unexpected delivery failures.



The benchmark records were also verified in PostgreSQL. All 12 experiment records were present.



## 5. Wall-Clock Performance Results



Wall-clock throughput measures processed events divided by total benchmark execution time.



| Workers | Runs | Mean execution time (s) | Mean throughput (events/s) |

|---:|---:|---:|---:|

| 1 | 3 | 14.383 | 662.86 |

| 2 | 3 | 11.607 | 821.58 |

| 3 | 3 | 10.300 | 923.54 |

| 4 | 3 | 8.085 | 1,176.56 |



Four workers achieved the highest measured wall-clock throughput.



Compared with one worker, four workers improved average throughput by approximately 77.4%.



## 6. Speedup and Parallel Efficiency



Speedup compares each configuration's mean throughput against the one-worker baseline.



Speedup = Configuration mean throughput / One-worker mean throughput



Parallel efficiency = Speedup / Number of workers



| Workers | Speedup | Parallel efficiency |

|---:|---:|---:|

| 1 | 1.00x | 100.0% |

| 2 | 1.24x | 62.0% |

| 3 | 1.39x | 46.5% |

| 4 | 1.77x | 44.4% |



The four-worker configuration achieved approximately 1.77 times the throughput of the one-worker baseline.



Scaling was not linear. Adding more workers improved throughput, but the efficiency percentage decreased as the worker count increased.



## 7. Processing-Window Throughput



Processing-window throughput measures processed events divided by the interval between the first and last processed events.



| Workers | Mean processing-window throughput (events/s) |

|---:|---:|

| 1 | 771.19 |

| 2 | 965.95 |

| 3 | 1,093.72 |

| 4 | 1,536.76 |



This measurement focuses on the processing interval rather than the complete benchmark execution.



It is different from wall-clock throughput and should be interpreted separately. Wall-clock throughput is the primary metric for comparing overall benchmark performance.



## 8. Resource Utilization



The benchmark records system CPU utilization, worker CPU utilization, system memory usage, and worker process memory usage.



Worker CPU utilization can exceed 100% because CPU usage is aggregated across processes and cores.



Resource measurements are useful for understanding the additional cost of running multiple workers. They should be interpreted alongside throughput because higher worker counts also require additional system resources.



## 9. Interpretation



The latest experiment shows that increasing the number of workers improved overall throughput in the tested environment.



The four-worker configuration achieved the best measured performance, with an average throughput of 1,176.56 events per second.



However, performance did not scale linearly with the worker count. Parallel efficiency decreased from 100% for one worker to approximately 44.4% for four workers.



Possible contributing factors include process-management overhead, resource contention, Kafka partition limits, database aggregation, and shared system resources.



The results demonstrate that adding workers can improve throughput, but the improvement depends on the system's available resources and architecture.



## 10. Limitations



- The experiment used three repetitions per worker configuration.

- All tests were conducted on one laptop.

- Results represent one workload configuration and should not be generalized to other hardware.

- System resource availability may vary during experiments.

- The experiment does not establish performance across multiple physical machines.

- The system uses a single Kafka broker and does not provide broker high availability.

- The results show measured scaling behavior, not ideal linear parallel speedup.



More repetitions, additional workload configurations, and testing on different hardware would improve confidence in the findings.



## 11. Earlier Pilot Experiment



An earlier pilot benchmark used 3,000 events per run and two repetitions per worker configuration.



In that preliminary experiment, two workers achieved the highest observed wall-clock throughput. The later 10,000-event experiment used three repetitions per configuration and produced different results.



The pilot and full benchmark are separate experiments and their measurements should not be combined.



## 12. Conclusion



The latest worker-scaling experiment completed 12 runs, with three repetitions for each configuration from one to four workers.



Four workers achieved the highest average wall-clock throughput at 1,176.56 events per second, compared with 662.86 events per second for one worker.



This represents approximately 1.77x speedup.



The experiment demonstrates the benefits and limitations of process-based parallelism in a Kafka event-processing pipeline. It also highlights why throughput, execution time, parallel efficiency, and resource utilization should be evaluated together.



## 13. Evidence



Raw benchmark results, structured JSON records, summary CSV data, and generated performance graphs are available in:



`docs/benchmark/`



The experiment results were also stored and verified in the PostgreSQL `experiment_results` table.
