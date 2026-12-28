# Spark Forensics Lab

**Would sorting tasks by duration reveal the most skewed partition?** I tested this with a Spark sort-merge join and inspected the event log one task at a time.

In the saved run, **task 37 read 73.6% of the shuffle records and ranked fifth by duration**. Three other tasks tied for the longest time. Each read less than 1% of the records.

| Stage 2 · 32 tasks | Shuffle records | Shuffle bytes | Duration |
|---|---:|---:|---:|
| Median across tasks | 9,370.5 | 111,429.5 | 379.5 ms |
| Task 37 | 809,447 | 6,701,597 | 1,353 ms |
| Task 8, one of the three longest | 9,486 | 112,573 | 1,992 ms |

The join had a clear imbalance in shuffle reads. The timing alone would have led me to investigate a different partition.

## Reproduce the finding

Run this from the repository root with Python 3.10 or newer. The saved log needs only the standard library.

```bash
PYTHONPATH=src python3 -m spark_forensics.eventlog_cli \
  tests/fixtures/real_skew_stage2.jsonl --stage-id 2
```

The analyzer reports `DATA_SKEW` for the stage. The [task breakdown](docs/first-real-run.md) shows how to identify the largest reader and the longest tasks independently.

## How it works

The [parser](src/spark_forensics/eventlog.py) reconstructs task metrics from Spark listener events. The [diagnostic rules](src/spark_forensics/diagnose.py) check shuffle imbalance, spill and JVM garbage collection. I use the results to choose a stage, then compare its task metrics with the join strategy in the physical plan.

- [Run the tests or generate a new event log](docs/05-runbook.md)
- [Compare adaptive execution and key salting](docs/experiment-02.md)
- [Inspect the saved fixtures and their provenance](tests/fixtures/README.md)
