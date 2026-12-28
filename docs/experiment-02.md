# Comparing adaptive execution and salting

The [baseline](first-real-run.md) shows how much of the shuffle a single task read. The next question is whether a different join strategy distributes that work more evenly while preserving every output row.

## Experiment design

The [comparison script](../experiments/02_join_mitigations.py) uses the same deterministic inputs, four local worker threads and 32 initial shuffle partitions. It disables automatic broadcast joins in each mode.

| Mode | Change | What to check |
|---|---|---|
| `baseline` | Adaptive execution off, join on the original key | Identify the join stage and its largest shuffle reader. |
| `aqe` | Adaptive skew join enabled, skew factor 2.0, threshold 1 MiB, partition coalescing off | Inspect the final adaptive plan to see whether Spark split a skewed partition. |
| `salted` | Adaptive execution off, 16 salt buckets for key zero | Check the resulting partition sizes and the cost of replicating the matching dimension row. |

For salting, the fact ID determines the bucket. The dimension row for key zero appears once per bucket, so each fact still has one matching row. Hashing the composite key can put multiple buckets in the same partition.

## Run all three modes

Use the [Spark environment](05-runbook.md) from the baseline. The script replaces each mode's event logs and results under `artifacts/experiment-01/`. Save any previous run you want to keep before starting.

```bash
.venv/bin/python experiments/02_join_mitigations.py --mode all
```

The script compares each candidate with the baseline on `id`, `key`, `value` and `dim_value`. It runs `exceptAll` in both directions, which detects missing rows, extra rows and differences in duplicate counts. Any difference raises an error. A successful comparison writes `artifacts/experiment-01/comparison-summary.json`.

## Evaluate the outcome

1. Confirm both equality checks passed in the current run. An older summary can remain after a failed run.
2. Match each selected stage to the executed join. The script chooses the largest shuffle by total bytes read among stages with at least two tasks. The selected stage can change with the plan.
3. Compare the largest record and byte shares, task durations and spill. Use the event log for metrics absent from the summary. The script only includes diagnostic evidence for rules that fired.
4. Repeat before comparing wall time. The timer includes input construction, plan printing and the Parquet write. Spark startup, shutdown and result comparison are outside the timer.

The repository includes a baseline stage excerpt. A measured comparison of all three modes remains open.
