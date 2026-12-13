# Stage 9B — Multithreaded Web Access Log Analyzer

## 1. Objective

This module adds a standalone web access-log analyzer to the Distributed Log Analytics project. It demonstrates serial processing, producer-consumer multithreading, synchronization, race conditions, and performance benchmarking.

It does not replace the existing Kafka pipeline.

## 2. Implementation

| Module | Responsibility |
|---|---|
| logformat.py | Parse and validate access-log entries |
| counting.py | Maintain HTTP status and IP counters |
| serial.py | Sequential log processing |
| pipeline.py | Producer-consumer threaded processing |
| race_demo.py | Demonstrate race conditions and locks |
| generate_logs.py | Generate synthetic access logs |
| benchmark.py | Compare serial and threaded performance |

The pipeline supports private counters, merged after processing, and shared counters protected by a lock.

## 3. Dataset and Correctness

A reproducible synthetic dataset of 100,000 lines was generated.

| Metric | Result |
|---|---:|
| Total lines | 100,000 |
| Valid lines | 100,000 |
| Invalid lines | 0 |
| HTTP 200 | 88,191 |
| HTTP 404 | 8,854 |
| HTTP 500 | 2,955 |

Both pipeline modes matched the serial analyzer's results, including HTTP status and IP counters.

## 4. Race Condition Demonstration

Four threads each perform 100 increments. Without synchronization, lost updates occur. With `threading.Lock`, the final counter consistently reaches the expected value of 400.


## 5. Automated Testing

The dedicated analyzer test suite completed successfully:

- 14 tests collected.
- 14 tests passed.
- Parsing and validation tested.
- Timestamp conversion tested.
- Counter updates and merging tested.
- Serial processing tested.
- Private and shared pipeline correctness tested.
- Empty-file and invalid-configuration behavior tested.

Test command: `python -m pytest tests/test_analyzer.py -v`

## 6. Benchmark Methodology

The benchmark used:

- Python 3.12.10
- 100,000 generated log lines
- 2 producer threads
- 1, 2, and 4 consumer threads
- 3 measured runs per configuration
- 1 warmup run
- Private and shared counter modes
- Serial execution as the reference

Kafka, PostgreSQL, and project-managed background processes were stopped during the clean benchmark to reduce resource interference.

Every threaded configuration was checked against the serial results.


## 7. Clean Benchmark Results

Mean execution times from the clean benchmark runs:

| Processing mode | Consumers | Mean time (seconds) | Speedup |
|---|---:|---:|---:|
| Serial | 0 | 0.354 | 1.00x |
| Private | 1 | 0.554 | 0.64x |
| Private | 2 | 0.575 | 0.62x |
| Private | 4 | 0.584 | 0.61x |
| Shared | 1 | 0.911 | 0.39x |
| Shared | 2 | 0.911 | 0.39x |
| Shared | 4 | 1.125 | 0.32x |

All configurations reported correct results.

Speedup is calculated as serial mean execution time divided by threaded mean execution time. Below 1.0x indicates slower execution than serial.


## 8. Performance Analysis and Python GIL

The benchmark did not show a performance improvement from multithreading for this workload.

The analyzer performs CPU-bound Python operations, including parsing, validation, and counter updates. In standard GIL-enabled CPython, the Global Interpreter Lock prevents multiple threads from executing Python bytecode simultaneously.

Thread scheduling, queue operations, synchronization, and shared-counter locking introduce additional overhead.

The private-counter mode performed better than the shared-counter mode because it avoids locking on every shared counter update.

Threading is not always slower. It can benefit I/O-bound workloads, and different implementations may produce different results.

For CPU-bound parallel execution, multiprocessing or native code that releases the GIL would be useful alternatives to investigate.

## 9. Experimental Limitations

- Results represent one laptop and one Python version.
- Input is synthetic rather than production access-log data.
- Execution times can vary with operating-system scheduling and background activity.
- The benchmark measures this implementation and workload, not every possible threading design.
- The initial benchmark with background services running showed unstable timings; the clean benchmark is used for the primary comparison.


## 10. Reproducibility

Generate the dataset:

`python -m analyzer.generate_logs --lines 100000 --output runtime/weblogs/access.log --seed 42`

Run the serial analyzer:

`python -m analyzer.serial --input runtime/weblogs/access.log`

Run the private pipeline:

`python -m analyzer.pipeline runtime/weblogs/access.log --producers 2 --consumers 2 --mode private --verify`

Run the shared pipeline:

`python -m analyzer.pipeline runtime/weblogs/access.log --producers 2 --consumers 4 --mode shared --verify`

Run the benchmark:

`python -m analyzer.benchmark --file runtime/weblogs/access.log --runs 3 --consumers 1 2 4 --producers 2 --modes private shared --warmup 1 --csv results/thread_benchmark_final.csv`

Run analyzer tests:

`python -m pytest tests/test_analyzer.py -v`

## 11. Conclusion

Stage 9B demonstrates correct serial and threaded web access-log analysis, producer-consumer coordination, race conditions, lock-based synchronization, and reproducible benchmarking.

For the tested CPU-bound workload, serial processing was the fastest approach. The experiment also showed the overhead of shared-state locking and the limitations of standard GIL-enabled Python threading for CPU-bound work.

The results provide a measured basis for considering multiprocessing or other parallel-processing approaches in future development.

