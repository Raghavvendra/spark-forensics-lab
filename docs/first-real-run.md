# Join skew in Stage 2

I ran a local join with Spark 4.2.0, Java 21 and Python 3.12 on four worker threads. I disabled broadcast joins and adaptive execution. The recorded plan showed a `SortMergeJoin` with `Exchange hashpartitioning(key, 32)` on both sides.

The [generator](../experiments/01_skew_workload.py) assigns key zero to the first 800,000 fact rows. The modulo expression assigns it to two more IDs, 800,000 and 900,000. That gives **800,002 of 1,000,000 fact rows** the same key.

The dimension has 100,000 distinct keys. Both inputs contribute to the 1,100,000 shuffle records. The expected join output is 1,000,000 rows because each fact has one matching dimension row. The script prints that expectation. Verifying the output requires reading the written data.

## Which task read the most data?

The [saved Stage 2 events](../tests/fixtures/real_skew_stage2.jsonl) contain 32 successful tasks. Here are the five longest, ordered by duration and then task ID.

| Task ID | Duration (ms) | Shuffle records | Shuffle bytes |
|---:|---:|---:|---:|
| 8 | 1,992 | 9,486 | 112,573 |
| 9 | 1,992 | 9,462 | 112,470 |
| 11 | 1,992 | 9,417 | 112,078 |
| 10 | 1,988 | 9,426 | 112,301 |
| 37 | 1,353 | 809,447 | 6,701,597 |

Task 37 read 809,447 of 1,100,000 records and 6,701,597 of 10,159,003 bytes. With 32 equal partitions, each would read 3.125% of the total. Task 37 read **23.55 times** that share by record count and **21.11 times** by bytes.

The median task took 379.5 ms. The longest tasks took 5.25 times the median, while task 37 took 3.57 times the median. The analyzer calculates the two maxima independently. Its stage-level flag cannot tell us why tasks 8, 9 and 11 took longest. No task reported memory or disk spill.

## Recalculate the task breakdown

Run from the repository root. The first column is the Spark task ID, which differs from the partition index.

```bash
PYTHONPATH=src python3 - <<'PY'
from pathlib import Path
from statistics import median
from spark_forensics.eventlog import parse_event_log

stage, = parse_event_log(Path("tests/fixtures/real_skew_stage2.jsonl"))
tasks = stage.tasks
ordered = sorted(tasks, key=lambda t: (-t.duration_ms, t.task_id))
for task in ordered[:5]:
    print(task.task_id, task.duration_ms, task.shuffle_read_records, task.shuffle_read_bytes)

for field in ("shuffle_read_records", "shuffle_read_bytes"):
    values = [getattr(t, field) for t in tasks]
    largest = max(tasks, key=lambda t: getattr(t, field))
    share = max(values) / sum(values)
    print(field, "task", largest.task_id, "total", sum(values), "median", median(values),
          f"share {share:.1%}", f"relative to equal share {share * len(tasks):.2f}x")
print("median ms", median(t.duration_ms for t in tasks))
print("tasks with spill", sum(bool(t.spill_memory_bytes or t.spill_disk_bytes) for t in tasks))
PY
```

## Repeatability

The original run notes recorded three trials. Only one stage excerpt is available for independent recalculation. Its rounded values match trial B.

| Trial | Largest record share | Largest byte share | Longest / median duration | Spill |
|---|---:|---:|---:|---:|
| A | 73.6% | 66% | 4.66× | 0 |
| B | 73.6% | 66% | 5.25× | 0 |
| C | 73.6% | 66% | 6.80× | 0 |

The rounded shares were stable across trials. Timing varied enough that I would use shuffle distribution to assess any [change to the join strategy](experiment-02.md) alongside runtime and output equality.
