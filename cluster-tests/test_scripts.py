"""Tests of the test scripts: each way a broken run could be reported as PASS. No cluster needed.

    python3 -m unittest test_scripts.py
"""
import contextlib
import io
import json
import os
import pathlib
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import check_run

HERE = pathlib.Path(__file__).resolve().parent
APP = "app-1-0001"


class Run:
    """A healthy run of two jobs and four tasks on executors 0 and 1. Tests break one thing at a time."""

    def __init__(self):
        self.events = []
        self.spans = [self.span("app", None, "spark.application", **{"spark.application.id": APP})]
        for job in (0, 1):
            self.event("JobStart")
            self.event("StageSubmitted")
            self.spans.append(self.span(f"j{job}", "app", "spark.job", **{"spark.job.result": "SUCCESS"}))
            self.spans.append(self.span(f"s{job}", f"j{job}", "spark.stage"))
            for executor in ("0", "1"):
                self.task_end(executor)
                self.spans.append(self.span(f"t{job}{executor}", f"s{job}", "spark.task.executor",
                                            role=f"executor-{executor}", **{"spark.task.result": "SUCCESS"}))
        self.job_ends = [{"Result": "JobSucceeded"}, {"Result": "JobSucceeded"}]
        self.metrics = {
            ("flare_task_duration_milliseconds_count", "task_result"): {"SUCCESS": 4.0},
            ("flare_task_duration_milliseconds_count", "executor_id"): {"0": 2.0, "1": 2.0},
            ("flare_job_duration_milliseconds_count", "job_result"): {"SUCCESS": 2.0},
            ("flare_application_duration_seconds_count", "application_result"): {"SUCCESS": 1.0},
        }

    def event(self, name, **fields):
        self.events.append({"Event": f"SparkListener{name}", **fields})

    def task_end(self, executor, reason="Success"):
        self.event("TaskEnd", **{"Task End Reason": {"Reason": reason},
                                 "Task Info": {"Host": f"host-{executor}", "Executor ID": executor}})

    @staticmethod
    def span(span_id, parent, kind, role="driver", **attributes):
        return {"id": span_id, "parent": parent or "", "kind": kind, "error": False, "start": 0, "attributes": attributes,
                "resource": {"service.name": "x", "flare.version": "1", "flare.role": role, "service.instance.id": role}}

    def get(self, span_id):
        return next(s for s in self.spans if s["id"] == span_id)

    def without(self, kind):
        self.spans = [s for s in self.spans if s["kind"] != kind]

    def fail_last_job(self, message):
        self.job_ends[1] = {"Result": "JobFailed", "Exception": {"Message": message}}
        self.metrics[("flare_job_duration_milliseconds_count", "job_result")] = {"SUCCESS": 1.0, "FAILED": 1.0}
        self.metrics[("flare_application_duration_seconds_count", "application_result")] = {"FAILED": 1.0}
        self.get("j1")["attributes"]["spark.job.result"] = "FAILED"
        self.get("j1")["error"] = True

    def lose_executor_1(self):
        """Executor 1 dies with one more task running, and takes everything it had not exported with it."""
        self.task_end("1", "ExecutorLostFailure")
        self.event("ExecutorRemoved", **{"Executor ID": "1", "Removed Reason": "Command exited with code 137"})
        self.spans = [s for s in self.spans if s["resource"]["flare.role"] != "executor-1"]
        self.metrics[("flare_task_duration_milliseconds_count", "task_result")] = {"SUCCESS": 2.0}
        self.metrics[("flare_task_duration_milliseconds_count", "executor_id")] = {"0": 2.0}
        self.metrics[("flare_task_lost_total", "reason")] = {"exited": 1.0}

    def check(self, *arguments):
        """The names of the failed checks, [] for PASS."""
        def metric(query):
            return next((v for (name, label), v in self.metrics.items()
                         if f"by ({label})" in query and f"({name}{{" in query), {})

        ends = [{"Event": "SparkListenerJobEnd", "Job Result": r} for r in self.job_ends]
        output = io.StringIO()
        with tempfile.TemporaryDirectory() as events, \
                mock.patch.object(check_run.telemetry, "application_traces", lambda service: ["t"]), \
                mock.patch.object(check_run.telemetry, "spans", lambda trace: self.spans), \
                mock.patch.object(check_run.telemetry, "metric", metric), contextlib.redirect_stdout(output):
            pathlib.Path(events, APP).write_text("\n".join(json.dumps(e) for e in self.events + ends))
            status = check_run.main(["run", APP, events, "--wait", "0", *arguments])
        first = output.getvalue().splitlines()[0]
        self_reported = first.split(": ", 1)[1].split(", ") if ": " in first else []
        assert (status == 0) == first.startswith("PASS") == (not self_reported), first
        return self_reported


class CheckRunTest(unittest.TestCase):
    def setUp(self):
        self.run_ = Run()

    def test_a_healthy_run_passes(self):
        self.assertEqual(self.run_.check(), [])

    def test_a_healthy_run_is_not_any_of_the_failures(self):
        for scenario in check_run.SCENARIOS:
            self.assertIn(f"{scenario} happened", self.run_.check("--expect", scenario))

    def test_missing_task_spans_fail_unless_the_run_did_not_trace_tasks(self):
        self.run_.without("spark.task.executor")
        self.assertEqual(self.run_.check(), ["a span for every task with its result"])
        self.assertEqual(self.run_.check("--granularity", "stages"), [])

    def test_task_spans_fail_a_run_that_did_not_trace_tasks(self):
        self.assertEqual(self.run_.check("--granularity", "stages"), ["no task spans"])

    def test_a_second_root_fails(self):
        next(s for s in self.run_.spans if s["id"] == "j1")["parent"] = ""
        self.assertEqual(self.run_.check(), ["the application is the only root span"])

    def test_an_orphan_fails(self):
        next(s for s in self.run_.spans if s["id"] == "j1")["parent"] = "gone"
        self.assertEqual(self.run_.check(), ["no orphan spans"])

    def test_an_ordinary_failed_job_is_not_an_interrupted_application(self):
        self.run_.fail_last_job("Job aborted due to stage failure")
        self.assertEqual(self.run_.check("--expect", "job-failed"), [])
        self.assertEqual(self.run_.check("--expect", "interrupted"), ["interrupted happened"])

    def test_a_job_cancelled_by_shutdown_is_an_interrupted_application(self):
        self.run_.fail_last_job("Job 1 cancelled because SparkContext was shut down")
        self.assertEqual(self.run_.check("--expect", "interrupted"), [])

    def test_a_job_whose_end_was_never_logged_is_an_interrupted_application(self):
        self.run_.fail_last_job("")
        self.run_.job_ends.pop()
        self.assertEqual(self.run_.check("--expect", "interrupted"), [])

    def test_an_unmeasured_job_fails(self):
        self.run_.metrics[("flare_job_duration_milliseconds_count", "job_result")] = {"SUCCESS": 1.0}
        self.assertEqual(self.run_.check(), ["every job measured with its result"])

    def test_a_wrong_application_result_fails(self):
        result = ("flare_application_duration_seconds_count", "application_result")
        self.run_.metrics[result] = {"FAILED": 1.0}
        self.assertEqual(self.run_.check(), ["the application measured with its result"])
        self.run_.fail_last_job("Job aborted due to stage failure")
        self.run_.metrics[result] = {"SUCCESS": 1.0}
        self.assertEqual(self.run_.check("--expect", "job-failed"), ["the application measured with its result"])

    def test_a_missing_unknown_or_mixed_flare_version_fails(self):
        for version in (None, "", "unknown"):
            for s in self.run_.spans:
                s["resource"]["flare.version"] = version
            self.assertEqual(self.run_.check(), ["one known Flare version"])
        for s in self.run_.spans:
            s["resource"]["flare.version"] = s["resource"]["flare.role"]
        self.assertEqual(self.run_.check(), ["one known Flare version"])

    def test_a_wrong_task_result_fails(self):
        task = next(s for s in self.run_.spans if s["id"] == "t00")
        task["attributes"]["spark.task.result"] = "KILLED"
        self.assertEqual(self.run_.check(), ["a span for every task with its result"])
        self.run_.metrics[("flare_task_duration_milliseconds_count", "task_result")] = {"SUCCESS": 3.0, "KILLED": 1.0}
        self.assertEqual(self.run_.check(), ["every task measured with its result", "a span for every task with its result"])

    def test_a_killed_copy_must_not_be_an_error(self):
        self.run_.events[2]["Task End Reason"]["Reason"] = "TaskKilled"
        task = next(s for s in self.run_.spans if s["id"] == "t00")
        task["attributes"]["spark.task.result"] = "KILLED"
        self.run_.metrics[("flare_task_duration_milliseconds_count", "task_result")] = {"SUCCESS": 3.0, "KILLED": 1.0}
        self.assertEqual(self.run_.check("--expect", "task-killed"), [])
        task["error"] = True
        self.assertEqual(self.run_.check("--expect", "task-killed"), ["task spans are errors only if they failed"])

    def test_error_statuses_on_the_wrong_tasks_do_not_cancel_out(self):
        self.run_.events[2]["Task End Reason"]["Reason"] = "TaskKilled"
        self.run_.events[3]["Task End Reason"]["Reason"] = "ExceptionFailure"
        killed, broken = self.run_.get("t00"), self.run_.get("t01")
        killed["attributes"]["spark.task.result"], broken["attributes"]["spark.task.result"] = "KILLED", "FAILED"
        self.run_.metrics[("flare_task_duration_milliseconds_count", "task_result")] = {
            "SUCCESS": 2.0, "KILLED": 1.0, "FAILED": 1.0}
        broken["error"] = True
        self.assertEqual(self.run_.check(), [])
        killed["error"], broken["error"] = True, False
        self.assertEqual(self.run_.check(), ["task spans are errors only if they failed"])

    def test_a_wrong_job_result_or_status_fails(self):
        self.run_.get("j1")["error"] = True
        self.assertEqual(self.run_.check(), ["job spans are errors only if they failed"])
        self.run_.get("j1")["attributes"]["spark.job.result"] = "FAILED"
        self.assertEqual(self.run_.check(), ["every job span has its result"])

    def test_a_killed_executor_may_lose_only_its_own_telemetry(self):
        self.run_.lose_executor_1()
        self.assertEqual(self.run_.check("--expect", "task-lost"), [])
        self.run_.metrics[("flare_task_duration_milliseconds_count", "executor_id")] = {"0": 1.0}
        self.run_.without("spark.task.executor")
        self.assertEqual(self.run_.check("--expect", "task-lost"), [
            "every task measured on the surviving executors", "a span for every task on the surviving executors"])


class NamesTest(unittest.TestCase):
    """The names the checks and this file's made-up telemetry use are names Flare emits."""

    SOURCE = HERE.parent / "src" / "main"

    @unittest.skipUnless(SOURCE.is_dir(), "needs Flare's source next to this folder")
    def test_flare_emits_every_name_used_here(self):
        flare = "".join(p.read_text(encoding="utf-8") for p in self.SOURCE.rglob("*") if p.suffix in (".scala", ".java"))
        used = "".join((HERE / name).read_text(encoding="utf-8")
                       for name in ("check_run.py", "check_fingerprints.py", "telemetry.py", "test_scripts.py"))
        # Prometheus names: flare_job_duration_milliseconds_count is flare.job.duration.
        metrics = {re.sub(r"_((milliseconds|seconds)_count|total)$", "", m).replace("_", ".")
                   for m in re.findall(r"\bflare(?:_[a-z]+)+", used)}
        names = set(re.findall(r'"((?:spark|flare)\.[a-z_.]+)"', used)) | metrics
        self.assertGreater(len(names), 12)
        self.assertEqual([n for n in sorted(names) if n not in flare], [])


@unittest.skipUnless(sys.platform == "linux", "needs Linux process tools")
class DriverPidTest(unittest.TestCase):
    """The process a test kills must be the driver run.sh started, whatever other command lines say."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = pathlib.Path(tmp.name, "out")
        self.out.mkdir()
        java = pathlib.Path(tmp.name, "java")  # Python under the name of the process a driver runs as
        java.symlink_to(sys.executable)
        self.submit = [str(java), "-c", "import time; print(flush=True); time.sleep(60)",
                       "org.apache.spark.deploy.SparkSubmit"]
        self.config = pathlib.Path(tmp.name, "cluster.env")
        self.config.write_text(f"OUT={self.out}; FLARE_JAR=f; AGENT_JAR=a; OTLP=o; GRAFANA=g; EVENTS=e\n")

    def start(self, command):
        process = subprocess.Popen(command, stdout=subprocess.PIPE, text=True, start_new_session=True)
        self.addCleanup(process.stdout.close)
        self.addCleanup(process.wait)
        self.addCleanup(os.killpg, process.pid, signal.SIGKILL)
        return process, process.stdout.readline().strip()  # once it has printed, its command line is its own

    def driver_pid(self, name):
        done = subprocess.run(["bash", "-c", 'source "$1"; driver_pid "$2"', "bash", HERE / "common.sh", name],
                              capture_output=True, text=True, env={**os.environ, "CONFIG": str(self.config)})
        return done.returncode, done.stdout.strip()

    def test_only_the_driver_that_was_started_is_found(self):
        self.start([*self.submit, "--name", "other", "job.py", "--name", "rc1.2-term"])
        self.start([*self.submit, "--name", "rc1X2-term", "job.py"])
        self.start([*self.submit, "--name", "rc1.2-term", "job.py"])
        self.assertEqual(self.driver_pid("rc1.2-term"), (1, ""))
        mine, _ = self.start([*self.submit, "--name", "rc1.2-term", "job.py"])
        (self.out / "rc1.2-term.pid").write_text(f"{mine.pid}\n")
        self.assertEqual(self.driver_pid("rc1.2-term"), (0, str(mine.pid)))

    def test_a_driver_behind_a_wrapper_is_found(self):
        self.start([*self.submit, "--name", "t", "job.py"])
        wrapper, driver = self.start(["bash", "-c", '"$@" & echo $!; wait', "bash", *self.submit, "--name", "t", "job.py"])
        (self.out / "t.pid").write_text(f"{wrapper.pid}\n")
        self.assertNotEqual(driver, str(wrapper.pid))
        self.assertEqual(self.driver_pid("t"), (0, driver))

    def test_a_run_that_has_ended_has_no_driver(self):
        self.start([*self.submit, "--name", "t", "job.py"])
        ended = subprocess.Popen(["true"])
        ended.wait()
        (self.out / "t.pid").write_text(f"{ended.pid}\n")
        self.assertEqual(self.driver_pid("t"), (1, ""))


class BatchTest(unittest.TestCase):
    """batch.sh with its run scripts and check_run.py replaced by stubs that exit as told."""

    def batch(self, *cases, run=0, run_local=0, check=0, prefix="t"):
        with tempfile.TemporaryDirectory() as tmp:
            here = pathlib.Path(tmp, "cluster-tests")
            here.mkdir()
            for name in ("batch.sh", "common.sh"):
                shutil.copy(HERE / name, here)
            for name, status in (("run.sh", run), ("run_local.sh", run_local)):
                (here / name).write_text(f'#!/bin/bash\necho app-1-0001 > "$OUT/$1.log"\nexit {status}\n',
                                         newline="\n")
                (here / name).chmod(0o755)
            (here / "check_run.py").write_text(f"raise SystemExit({check})")
            (here / "check_fingerprints.py").write_text("")
            (here / "cluster.env").write_text(
                "export OUT=$HERE/out\nFLARE_JAR=f; AGENT_JAR=a; OTLP=o; GRAFANA=g; EVENTS=e; VICTIM=v; VICTIM_ADDRESS=v\n"
                "SLOW_HOST=s; TPCH_DATA=d; TPCH_QUERIES=q; TPCDS_DATA=d; TPCDS_QUERIES=q\nSSH=(false)\n"
                # Nothing is ever running here, so do not wait for it.
                "seq() { echo 1; }; sleep() { :; }\n", newline="\n")
            environment = {k: v for k, v in os.environ.items() if k not in ("OUT", "CONFIG")}
            done = subprocess.run(["bash", str(here / "batch.sh"), prefix, *cases], capture_output=True, text=True,
                                  env=environment)
            return done.returncode, done.stdout

    def test_finished_runs_with_matching_telemetry_pass(self):
        status, output = self.batch("tpch", "local", "spec", "tpcds")
        self.assertEqual(status, 0, output)

    def test_an_application_that_fails_is_not_hidden_by_matching_telemetry(self):
        for case in ("tpch", "spec", "tpcds"):
            status, output = self.batch(case, run=3)
            self.assertEqual(status, 1, output)
            self.assertIn("the application exited with 3", output)
        self.assertEqual(self.batch("local", run_local=1)[0], 1)

    def test_a_name_that_is_not_plain_is_refused(self):
        self.assertEqual(self.batch("tpch", prefix="a/b")[0], 2)
        self.assertEqual(self.batch("tpch", prefix="a b")[0], 2)

    def test_telemetry_that_does_not_match_fails(self):
        self.assertEqual(self.batch("tpch", "local", check=1)[0], 2)

    def test_a_signal_that_was_not_sent_fails(self):
        for case, run in (("decom", 0), ("kill", 0), ("term", 1)):
            status, output = self.batch(case, run=run)
            self.assertEqual(status, 1, output)
            self.assertIn("the signal was not sent", output)

    def test_an_application_that_survives_sigterm_fails(self):
        self.assertIn("finished in spite of SIGTERM", self.batch("term")[1])


if __name__ == "__main__":
    unittest.main()
