# Running the analyzer

Run the commands from the repository root. Replaying the [saved stage](first-real-run.md) and running the unit tests require no Spark installation.

## Set up a local environment

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -e '.[dev]' zstandard
.venv/bin/python -m pytest -q
.venv/bin/spark-forensics-analyze tests/fixtures/real_skew_stage2.jsonl --stage-id 2
```

The CLI accepts a plain event log, a gzip file or a rolling log directory. The optional `zstandard` package enables Zstandard logs and the corresponding test. Decompress LZ4 and Snappy files first.

## Interpret a stage

The parser groups events by stage attempt and keeps one successful task attempt per partition index. Check the stage status and task count before interpreting the result. A partial log can produce an incomplete picture.

The rules require at least two tasks. The default thresholds are configurable with the CLI.

| Signal | Default condition |
|---|---|
| `DATA_SKEW` | Longest duration ≥ 3× median and largest shuffle read ≥ 2.5× the equal share by bytes or records |
| `SPILL_PRESSURE` | Sum of memory and disk spill counters ≥ 10% of input bytes plus shuffle bytes read, with a positive denominator |
| `GC_PRESSURE` | JVM GC time ≥ 20% of executor run time on the selected longest task, with a positive run time |

The spill ratio is a diagnostic heuristic. The two spill counters measure different representations of data. For a duration tie, the GC rule checks only the first longest task in the parsed order. Inspect all tied tasks before drawing a conclusion.

## Generate a new baseline

The recorded environment used Python 3.12 and Java 21. The Spark extra installs PySpark 4.2.x. The workload overwrites `artifacts/skew-result/`. Preserve any earlier output you want to compare.

```bash
java -version
.venv/bin/python -m pip install -e '.[spark]'
.venv/bin/python experiments/01_skew_workload.py
ls -lt artifacts/spark-events/
```

Check the printed plan for a sort-merge join and two exchanges on the key. Choose the log for the completed run and inspect all stages first. Stage IDs can change across executions.

```bash
read -r -p "Path to the completed event log " log
.venv/bin/spark-forensics-analyze "$log"
```

Use `--stage-id` to focus on the join stage. Compare the largest reader with the longest tasks using the [task breakdown](first-real-run.md), adjusting the path and selecting the stage by ID when the log contains multiple stages.
