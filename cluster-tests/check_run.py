"""Compare what Flare exported for one run with Spark's own event log.

    python3 check_run.py NAME APP_ID EVENTS_DIR [--local] [--expect SCENARIO] [--log DRIVER_LOG]

Prints PASS, or CHECK with the checks that failed, then the counts from both sides. Exits with 1 if
any check failed. Telemetry takes a few seconds to arrive, so a failing check is retried for --wait
seconds before it counts.

--expect names the failure the run was meant to cause. If it did not happen the check fails, so a
failure test that never triggered cannot pass.
"""
import argparse
import collections
import glob
import json
import sys
import time

import telemetry

SCENARIOS = ["job-failed", "task-killed", "task-lost", "decommissioned", "interrupted"]

parser = argparse.ArgumentParser()
parser.add_argument("name")
parser.add_argument("app_id")
parser.add_argument("events")
parser.add_argument("--local", action="store_true", help="one JVM and one service name: driver and executor")
parser.add_argument("--expect", choices=SCENARIOS)
parser.add_argument("--log", help="the driver's log, to check that Spark dropped no listener events")
parser.add_argument("--wait", type=int, default=90)
args = parser.parse_args()
driver, executor = (args.name, args.name) if args.local else (f"{args.name}-driver", f"{args.name}-executor")


def read_event_log():
    """Counts of what Spark did: (events, job results, task end reasons, tasks per host)."""
    files = (sorted(glob.glob(f"{args.events}/eventlog_v2_{args.app_id}/events_*"))
             or glob.glob(f"{args.events}/{args.app_id}*"))
    if not files:
        sys.exit(f"no event log for {args.app_id} in {args.events}")
    did, jobs, reasons, hosts = (collections.Counter() for _ in range(4))
    removed, decommissioned = set(), set()  # Spark reports a decommissioned executor twice
    for path in files:
        with open(path) as fh:
            for line in fh:
                event = json.loads(line)
                name = event["Event"]
                if name == "SparkListenerJobStart":
                    did["job"] += 1
                elif name == "SparkListenerJobEnd":
                    jobs[event["Job Result"]["Result"]] += 1
                elif name == "SparkListenerStageSubmitted":
                    did["stage"] += 1
                elif name.endswith("SparkListenerSQLExecutionStart"):
                    did["sql"] += 1
                elif name == "SparkListenerExecutorRemoved":
                    removed.add(event["Executor ID"])
                    if "decommission" in event["Removed Reason"].lower():
                        decommissioned.add(event["Executor ID"])
                elif name == "SparkListenerTaskEnd":
                    did["task"] += 1
                    reasons[event["Task End Reason"]["Reason"]] += 1
                    hosts[event["Task Info"]["Host"]] += 1
    if removed:
        did.update({"executor removed": len(removed), "executor decommissioned": len(decommissioned)})
    return did, jobs, reasons, hosts


def dropped_events():
    if not args.log:
        return 0
    with open(args.log, errors="replace") as fh:
        return sum("Dropping event from queue" in line for line in fh)


did, jobs, reasons, hosts = read_event_log()
dropped = dropped_events()


def compare():
    """(failed checks, report lines)"""
    traces = telemetry.application_traces(driver)
    spans = telemetry.spans(traces[0]) if traces else []
    kinds = collections.Counter(s["kind"] for s in spans)
    errors = collections.Counter(s["kind"] for s in spans if s["error"])
    ids = {s["id"] for s in spans}
    orphans = sum(1 for s in spans if s["parent"] and s["parent"] not in ids)
    root = next((s["attributes"] for s in spans if s["kind"] == "spark.application"), {})
    results = collections.Counter(s["attributes"].get("spark.task.result")
                                  for s in spans if s["kind"] == "spark.task.executor")
    jvms = collections.defaultdict(set)
    for s in spans:
        r = s["resource"]
        jvms[(r.get("service.name"), r.get("flare.version"))].add(r.get("service.instance.id"))

    def total(metric, label, service):
        return telemetry.metric(f'sum by ({label}) (max_over_time({metric}{{job="{service}"}}[WINDOW]))')

    tasks = total("flare_task_duration_milliseconds_count", "task_result", executor)
    job_results = total("flare_job_duration_milliseconds_count", "job_result", driver)
    app = total("flare_application_duration_seconds_count", "application_result", driver)
    lost = total("flare_task_lost_total", "reason", driver)
    measured = sum(tasks.values()) + sum(lost.values())
    task_spans = kinds["spark.task.executor"]

    expected_jobs = {label: n for label, n in
                     (("SUCCESS", jobs["JobSucceeded"]), ("FAILED", did["job"] - jobs["JobSucceeded"])) if n}

    happened = {
        "job-failed": jobs["JobFailed"] > 0 and app == {"FAILED": 1},
        # A killed copy is a normal outcome of speculation, so it must not look like an error.
        "task-killed": (reasons["TaskKilled"] > 0 and results["KILLED"] == reasons["TaskKilled"]
                        and not errors["spark.task.executor"]),
        "task-lost": (reasons["ExecutorLostFailure"] > 0
                      and sum(lost.values()) == reasons["ExecutorLostFailure"]),
        "decommissioned": did["executor decommissioned"] > 0 and did["task"] > 0,
        "interrupted": did["job"] > jobs["JobSucceeded"] and did["task"] > 0 and app == {"FAILED": 1},
    }
    checks = {
        "Spark ran tasks": did["task"] > 0,
        "one application under this name": len(traces) == 1 and sum(app.values()) == 1,
        "one root span": kinds["spark.application"] == 1,
        "the root has the application id": root.get("spark.application.id") == args.app_id,
        "no orphan spans": bool(spans) and orphans == 0,
        "a span for every job": kinds["spark.job"] == did["job"],
        "a span for every stage": kinds["spark.stage"] == did["stage"],
        "a span for every SQL execution": kinds["spark.sql"] == did["sql"],
        "every job measured with its result": job_results == expected_jobs,
        "one Flare version": len({version for _, version in jvms}) == 1,
        "no dropped listener events": dropped == 0,
    }
    if args.expect:
        checks[f"{args.expect} happened"] = happened[args.expect]
    if args.expect != "task-lost":  # a killed JVM takes what it had not exported yet with it
        checks["every task measured"] = measured == did["task"]
        # None at all is a run without task spans.
        checks["a span for every task"] = task_spans in (0, did["task"])
    report = [
        f"Spark:   {dict(did)} jobs {dict(jobs)} tasks {dict(reasons)} by host {dict(hosts)}",
        f"spans:   {dict(kinds)} orphans {orphans} errors {dict(errors)} task results {dict(results)}",
        f"metrics: tasks {tasks} jobs {job_results} application {app} lost {lost}",
        "Flare:   " + ", ".join(f"{service} {version} on {len(i)} JVM(s)" for (service, version), i in jvms.items()),
    ]
    if args.expect == "task-lost":
        report.append(f"the killed JVMs had not exported {did['task'] - measured:.0f} task measurements"
                      f" and {did['task'] - task_spans} task spans")
    return [name for name, ok in checks.items() if not ok], report


deadline = time.time() + args.wait
while True:
    failed, report = compare()
    if not failed or time.time() > deadline:
        break
    time.sleep(10)
print(f"{'CHECK' if failed else 'PASS'}  {args.name} {args.app_id}{': ' + ', '.join(failed) if failed else ''}")
for line in report:
    print("  ", line)
sys.exit(bool(failed))
