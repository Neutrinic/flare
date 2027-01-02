"""Compare what Flare exported for one run with Spark's own event log.

    python3 check_run.py NAME APP_ID EVENTS_DIR [--granularity stages] [--local] [--expect SCENARIO]
                         [--log DRIVER_LOG]

Prints PASS, or CHECK with the checks that failed, then the counts from both sides. Exits with 1 if
any check failed. Telemetry takes a few seconds to arrive, so a failing check is retried for --wait
seconds before it counts.

--expect names the failure the run was meant to cause. If it did not happen the check fails, so a
failure test that never triggered cannot pass.

It compares telemetry with what Spark did, not with what the job was meant to do: a job that gives up
halfway can pass. batch.sh checks the exit status as well.
"""
import argparse
import collections
import glob
import json
import sys
import time

import telemetry

SCENARIOS = ["job-failed", "task-killed", "task-lost", "decommissioned", "interrupted"]


class EventLog:
    """What Spark says it did."""

    def __init__(self, events, app_id):
        files = (sorted(glob.glob(f"{events}/eventlog_v2_{app_id}/events_*"))
                 or glob.glob(f"{events}/{app_id}*"))
        if not files:
            sys.exit(f"no event log for {app_id} in {events}")
        self.did = collections.Counter()  # jobs, stages, SQL executions and tasks
        self.job_results = collections.Counter()
        self.task_reasons = collections.Counter()
        self.hosts = collections.Counter()
        self.executor_tasks = collections.Counter()
        self.shut_down_jobs = 0  # cancelled because the SparkContext stopped under them
        # Sets, because Spark reports a decommissioned executor twice.
        self.removed, self.decommissioned = set(), set()
        for path in files:
            with open(path) as fh:
                for line in fh:
                    self._read(json.loads(line))
        # A driver that is going down may not get to log the end of the job it was running.
        self.unfinished_jobs = self.did["job"] - sum(self.job_results.values())

    def _read(self, event):
        name = event["Event"]
        if name == "SparkListenerJobStart":
            self.did["job"] += 1
        elif name == "SparkListenerJobEnd":
            result = event["Job Result"]
            self.job_results[result["Result"]] += 1
            self.shut_down_jobs += "SparkContext was shut down" in str(result.get("Exception", ""))
        elif name == "SparkListenerStageSubmitted":
            self.did["stage"] += 1
        elif name.endswith("SparkListenerSQLExecutionStart"):
            self.did["sql"] += 1
        elif name == "SparkListenerExecutorRemoved":
            self.removed.add(event["Executor ID"])
            if "decommission" in event["Removed Reason"].lower():
                self.decommissioned.add(event["Executor ID"])
        elif name == "SparkListenerTaskEnd":
            self.did["task"] += 1
            self.task_reasons[event["Task End Reason"]["Reason"]] += 1
            self.hosts[event["Task Info"]["Host"]] += 1
            self.executor_tasks[event["Task Info"]["Executor ID"]] += 1

    def task_results(self):
        """Tasks per result, in Flare's words. A task lost with its executor has none: the driver counts it."""
        other = self.did["task"] - sum(self.task_reasons[r] for r in ("Success", "TaskKilled", "ExecutorLostFailure"))
        results = {"SUCCESS": self.task_reasons["Success"], "KILLED": self.task_reasons["TaskKilled"], "FAILED": other}
        return {result: n for result, n in results.items() if n}

    def survivors(self, counts):
        """Counts per executor without the executors that were removed, and without zeros."""
        return {e: n for e, n in counts.items() if e not in self.removed and n}


def dropped_events(log):
    with open(log, errors="replace") as fh:
        return sum("Dropping event from queue" in line for line in fh)


def errors_match(spans, result):
    return all(s["error"] == (s["attributes"].get(result) == "FAILED") for s in spans)


def compare(args, spark, dropped):
    """(names of the failed checks, report lines)"""
    did = spark.did
    driver, executor = (args.name, args.name) if args.local else (f"{args.name}-driver", f"{args.name}-executor")
    traces = telemetry.application_traces(driver)
    spans = telemetry.spans(traces[0]) if traces else []
    kinds = collections.Counter(s["kind"] for s in spans)
    errors = collections.Counter(s["kind"] for s in spans if s["error"])
    ids = {s["id"] for s in spans}
    roots = [s for s in spans if not s["parent"]]
    orphans = sum(1 for s in spans if s["parent"] and s["parent"] not in ids)
    application = next((s["attributes"] for s in spans if s["kind"] == "spark.application"), {})
    task_spans = [s for s in spans if s["kind"] == "spark.task.executor"]
    results = collections.Counter(s["attributes"].get("spark.task.result") for s in task_spans)
    jvms = collections.defaultdict(set)
    for s in spans:
        r = s["resource"]
        jvms[(r.get("service.name"), r.get("flare.version"))].add(r.get("service.instance.id"))

    def total(metric, label, service):
        return telemetry.metric(f'sum by ({label}) (max_over_time({metric}{{job="{service}"}}[WINDOW]))')

    tasks = total("flare_task_duration_milliseconds_count", "task_result", executor)
    executor_measured = total("flare_task_duration_milliseconds_count", "executor_id", executor)
    job_results = total("flare_job_duration_milliseconds_count", "job_result", driver)
    app = total("flare_application_duration_seconds_count", "application_result", driver)
    lost = total("flare_task_lost_total", "reason", driver)
    measured = sum(tasks.values()) + sum(lost.values())

    succeeded = spark.job_results["JobSucceeded"]
    expected_jobs = {label: n for label, n in (("SUCCESS", succeeded), ("FAILED", did["job"] - succeeded)) if n}
    expected_tasks = spark.task_results()
    versions = {version for _, version in jvms}
    checks = {
        "Spark ran tasks": did["task"] > 0,
        "one application under this name": len(traces) == 1 and sum(app.values()) == 1,
        # Flare calls an application FAILED if any of its jobs failed or was still running at the end.
        "the application measured with its result": set(app) == {"FAILED" if "FAILED" in expected_jobs else "SUCCESS"},
        "the application is the only root span": [s["kind"] for s in roots] == ["spark.application"],
        "one application span": kinds["spark.application"] == 1,
        "the root has the application id": application.get("spark.application.id") == args.app_id,
        "no orphan spans": bool(spans) and orphans == 0,
        "a span for every job": kinds["spark.job"] == did["job"],
        "a span for every stage": kinds["spark.stage"] == did["stage"],
        "a span for every SQL execution": kinds["spark.sql"] == did["sql"],
        "every job measured with its result": job_results == expected_jobs,
        "one known Flare version": len(versions) == 1 and not versions & {None, "", "unknown"},
        "no dropped listener events": dropped == 0,
    }
    if args.expect == "task-lost":
        # A killed JVM takes what it had not exported yet with it. The others must be complete.
        expected = spark.survivors(spark.executor_tasks)
        checks["every task measured on the surviving executors"] = (
            bool(expected) and spark.survivors(executor_measured) == expected)
        if args.granularity == "all":
            spans_by_executor = collections.Counter(
                (s["resource"].get("flare.role") or "").replace("executor-", "", 1) for s in task_spans)
            checks["a span for every task on the surviving executors"] = (
                spark.survivors(spans_by_executor) == expected)
    else:
        checks["every task measured with its result"] = tasks == expected_tasks and not lost
        if args.granularity == "all":
            checks["a span for every task with its result"] = results == expected_tasks
        else:
            checks["no task spans"] = not task_spans
    # Span by span, so that two mistakes can't cancel out. Only a failure is an error: a killed copy is a
    # normal outcome of speculation.
    job_spans = [s for s in spans if s["kind"] == "spark.job"]
    checks["task spans are errors only if they failed"] = errors_match(task_spans, "spark.task.result")
    checks["job spans are errors only if they failed"] = errors_match(job_spans, "spark.job.result")
    if args.expect != "interrupted":  # the job that was running has no result
        checks["every job span has its result"] = expected_jobs == collections.Counter(
            s["attributes"].get("spark.job.result") for s in job_spans)
    if args.expect:
        checks[f"{args.expect} happened"] = {
            "job-failed": spark.job_results["JobFailed"] > 0,
            "task-killed": spark.task_reasons["TaskKilled"] > 0,
            "task-lost": (spark.task_reasons["ExecutorLostFailure"] > 0
                          and sum(lost.values()) == spark.task_reasons["ExecutorLostFailure"]),
            "decommissioned": bool(spark.decommissioned),
            # Not just any failed job: one that was running when the driver went down.
            "interrupted": spark.shut_down_jobs + spark.unfinished_jobs > 0,
        }[args.expect]

    report = [
        f"Spark:   {dict(did)} jobs {dict(spark.job_results)} tasks {dict(spark.task_reasons)}"
        f" by host {dict(spark.hosts)}",
        f"spans:   {dict(kinds)} orphans {orphans} errors {dict(errors)} task results {dict(results)}",
        f"metrics: tasks {tasks} jobs {job_results} application {app} lost {lost}",
        "Flare:   " + ", ".join(f"{service} {version} on {len(i)} JVM(s)" for (service, version), i in jvms.items()),
    ]
    if spark.removed:
        report.append(f"executors removed: {len(spark.removed)}, of which decommissioned: {len(spark.decommissioned)}")
    if args.expect == "task-lost":
        report.append(f"the killed JVMs had not exported {did['task'] - measured:.0f} task measurements"
                      f" and {did['task'] - len(task_spans)} task spans")
    return [name for name, ok in checks.items() if not ok], report


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("name")
    parser.add_argument("app_id")
    parser.add_argument("events")
    parser.add_argument("--granularity", choices=["stages", "all"], default="all",
                        help="what the run traced. all (the default) needs a span for every task, stages none")
    parser.add_argument("--local", action="store_true", help="one JVM and one service name: driver and executor")
    parser.add_argument("--expect", choices=SCENARIOS)
    parser.add_argument("--log", help="the driver's log, to check that Spark dropped no listener events")
    parser.add_argument("--wait", type=int, default=90)
    args = parser.parse_args(argv)
    spark = EventLog(args.events, args.app_id)
    dropped = dropped_events(args.log) if args.log else 0
    deadline = time.time() + args.wait
    while True:
        failed, report = compare(args, spark, dropped)
        if not failed or time.time() >= deadline:
            break
        time.sleep(10)
    print(f"{'CHECK' if failed else 'PASS'}  {args.name} {args.app_id}{': ' + ', '.join(failed) if failed else ''}")
    for line in report:
        print("  ", line)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
