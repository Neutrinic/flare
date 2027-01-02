# Cluster tests

End-to-end checks of Flare on a real Spark standalone cluster: healthy runs and failures, each compared
with Spark's own event log. They cover what the unit and agent tests can't, such as executors that are
killed while they run tasks. Run them before a release, and after changing the agent version.

| Case | What happens | What must be true |
|---|---|---|
| `tpch` | 22 TPC-H-derived queries, with task spans | |
| `local` | A job fails, in local mode | The application is `FAILED` |
| `spec` | Speculative copies beat a slow host | Killed copies are `KILLED`, not errors |
| `decom` | One worker's executors are decommissioned | No telemetry is lost |
| `term` | The driver gets SIGTERM during a job | The application is `FAILED` and its trace is complete |
| `kill` | One worker's executors are killed outright | Every lost task is on `flare.task.lost` |
| `tpcds` | TPC-DS-derived queries, twice, without task spans | |

Every case also checks that the application ended as it should, and that there is one trace whose only root
is the application, no orphans, a span for every job, stage and SQL execution Spark ran, every job measured
with its result, the right application result, one known Flare version on every JVM, and no dropped listener
events. Every task must be measured and, where tasks are traced, have a span, both with the right result. In
`kill` the executors that survived must have all of theirs.

The workloads are derived from TPC-H and TPC-DS. Their timings aren't benchmark results and aren't
comparable with published ones. For Flare's overhead, see [`benchmarks/`](../benchmarks/README.md).

## Setup

You need:

- A Spark standalone cluster with at least two workers, and passwordless SSH from the node you run
  this on to the others. That node is the driver.
- Python 3 on every node, and `curl` on the driver.
- Grafana with Tempo and Prometheus (or Mimir) data sources it can read without signing in, such as the
  `grafana/otel-lgtm` image. Tempo must accept the whole `tpch` trace, about 2,700 spans at scale factor 5.

1. Put the Flare JAR and the agent JAR at the same path on every node.
2. Generate the TPC-H data with [`benchmarks/tpch_generate.py`](../benchmarks/tpch_generate.py) and the
   TPC-DS data with [`jobs/tpcds_generate.py`](jobs/tpcds_generate.py), and copy both to every node.
3. Copy Spark's TPC-DS query texts, `sql/core/src/test/resources/tpcds/` in its source, to the driver.
   `q30` fails on this data with or without Flare, because it names a column the data doesn't have, so
   `cluster.env` lists it in `TPCDS_KNOWN_FAILURES`. Any other failed query fails the case.
4. Copy `cluster.env.example` to `cluster.env` and edit it.

## Run

```bash
./batch.sh rc1                # every case
./batch.sh rc2 tpch kill      # some of them
```

The first argument names the runs, such as `rc1-tpch`, and must be new each time. Metrics are looked up by
service name, so a second run under one name would double every count.

A case prints `PASS`, or `CHECK` with what didn't hold, and a `PROBLEM` line for anything that fails it. Logs and results go to `out/`. Start a long batch
with `nohup` or in `tmux`: it stops if its SSH session drops.

To run your own job the same way:

```bash
./run.sh my-test all my_job.py
python3 check_run.py my-test app-20270101120000-0001 /var/lib/spark/events
```

Add `--granularity stages` if the run didn't trace tasks. `check_run.py` reads `GRAFANA`, `TEMPO_UID` and `PROMETHEUS_UID` from the environment, and looks back three
hours.

## Safeguards

- **Mixed JARs:** `run.sh` refuses to start if a worker has a different Flare or agent JAR.
- **Empty failure tests:** a signal is sent only once the victim is running tasks, and the case fails if the
  signal wasn't sent or the failure never happened.
- **Jobs that give up halfway:** a case fails if its application exits with an error, even if its telemetry is
  complete.
- **Crash loops:** `run.sh` stops a run after 15 executor deaths. Spark relaunches them without limit.

`test_scripts.py` tests the scripts themselves, without a cluster, and runs in CI:

```bash
python3 -m unittest test_scripts.py
```
