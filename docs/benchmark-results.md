# Benchmark Results: Kafka Worker Process Scaling

## 1\. Objective

Evaluate how increasing the number of Kafka log-processing worker processes affects throughput, execution time, and parallel efficiency.

The experiment compares one, two, three, and four worker processes.

## 2\. Test Environment

|Component|Configuration|
|-|-|
|Operating system|Windows 11 Pro Education|
|Processor|AMD Ryzen 5 7430U|
|Reported logical CPU count|12|
|Installed RAM|Approximately 7.4 GB|
|Python|3.12.10|
|Kafka|Apache Kafka 4.3.1|
|PostgreSQL|PostgreSQL 17.10|

The experiments were conducted on the main development laptop. Results represent this test environment and should not be generalized to higher-capacity hardware.

## 3\. Workload Configuration

|Parameter|Value|
|-|-:|
|Events generated per run|3,000|
|Repetitions|2 per worker configuration|
|Warm-up events|200|
|Batch size|100|
|CPU work|2,000|
|Invalid-event ratio|5%|
|Producer rate|Unlimited|
|Worker configurations|1, 2, 3, 4|

The benchmark was executed in two sessions:

* Session 1: one and two workers.
* Session 2: one, three, and four workers.

Each session included its own one-worker baseline.

## 4\. Event Accounting

All benchmark runs successfully delivered 3,000 events to Kafka.

|Events|Run with 125 invalid events|Run with 141 invalid events|
|-|-:|-:|
|Generated|3,000|3,000|
|Delivered|3,000|3,000|
|Processed|2,875|2,859|
|Rejected as invalid|125|141|
|Undelivered|0|0|

The rejected events were intentionally generated invalid inputs. They are not unexpected system failures.

## 5\. Wall-Clock Throughput Results

The following values are the mean throughput across the available measured runs.

|Workers|Repetitions|Mean throughput (events/s)|
|-:|-:|-:|
|1|4|522.77|
|2|2|663.40|
|3|2|657.69|
|4|2|653.69|

The combined one-worker baseline is 522.765 events per second.

Speedup is calculated as:

Speedup = Configuration throughput / One-worker baseline throughput

Parallel efficiency is calculated as:

Parallel efficiency = Speedup / Number of workers

## 6\. Speedup and Parallel Efficiency

|Workers|Speedup|Parallel efficiency|
|-:|-:|-:|
|1|1.000x|100.0%|
|2|1.269x|63.5%|
|3|1.258x|41.9%|
|4|1.250x|31.3%|

Two workers achieved the highest measured wall-clock throughput, approximately 26.9% above the combined one-worker baseline.

Adding a third or fourth worker did not improve throughput further. Parallel efficiency decreased as more worker processes were added.

## 7\. Processing-Window Throughput

Processing-window throughput measures processed events divided by the time between the first and last processed events.

|Workers|Mean processing-window throughput (events/s)|
|-:|-:|
|1|855.89|
|2|1,007.21|
|3|963.75|
|4|1,237.11|

This metric measures a narrower processing interval. It must not be confused with wall-clock throughput, which measures the complete benchmark execution interval.

The two metrics provide different views of pipeline performance and should be presented separately.

## 8\. Resource Observations

Worker memory usage increased as additional worker processes were introduced.

Examples from the first measured run in each configuration:

|Workers|Average worker RSS|
|-:|-:|
|1|37.62 MB|
|2|74.30 MB|
|3|110.87 MB|
|4|148.17 MB|

These are individual-run observations, not averages across every repetition.

The results illustrate the additional memory cost of running more worker processes.

## 9\. Interpretation

The experiments indicate that adding a second worker improved overall throughput in the tested environment.

However, increasing the worker count to three or four did not produce additional wall-clock throughput gains.

Possible contributing factors include process-management overhead, resource contention, Kafka partition limits, and the available hardware capacity.

The results suggest that worker scaling does not necessarily produce linear performance improvements.

## 10\. Limitations

* Only two measured repetitions were performed for each worker configuration.
* The experiments were conducted in two separate benchmark sessions.
* The combined one-worker baseline pools measurements from both sessions.
* System resource availability may vary between sessions.
* The results represent one laptop and one workload configuration.
* These measurements are preliminary and are not statistically conclusive.

Further experiments with more repetitions, controlled resource conditions, and additional hardware configurations would improve confidence in the findings.

## 11\. Conclusion

In these preliminary experiments, two worker processes achieved the highest observed wall-clock throughput at approximately 663.40 events per second.

Three and four workers did not provide additional throughput benefits. This demonstrates diminishing returns from increasing worker count in the tested environment.

The experiment provides practical evidence of process-based scaling, workload distribution, and the importance of measuring both throughput and resource overhead.
