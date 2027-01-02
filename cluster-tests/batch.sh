#!/bin/bash
# batch.sh PREFIX [CASES...]: run the test cases one after another and check each against Spark's event log.
#
# PREFIX must be new: each run is named PREFIX-CASE. CASES picks some of these (default: all):
#   tpch   every TPC-H-derived query, with task spans
#   local  a failing job, in local mode
#   spec   speculative execution, with one slow host
#   decom  one worker's executors decommissioned while they run tasks
#   term   the driver stopped with SIGTERM during a job
#   kill   one worker's executors killed while they run tasks
#   tpcds  every TPC-DS-derived query twice, without task spans
#
# A case passes if the signal it sends arrives, the application exits as it should and its telemetry matches
# Spark's event log. Exits with the number of cases that did not pass.
set -u
source "$(dirname "$0")/common.sh"
prefix=$1; shift
cases=("${@:-}"); [ -n "${cases[0]}" ] || cases=(tpch local spec decom term kill tpcds)
for case in "${cases[@]}"; do new_run "$prefix-$case"; done  # refuse before running anything
failed=()
problem() { echo "   PROBLEM: $*"; problems+=("$*"); }

tpch() { # NAME
  # The cluster's own log level, because run.sh and busy read executor changes from the driver's log.
  "$HERE/run.sh" "$1" all "$HERE/../benchmarks/tpch.py" --data "$TPCH_DATA" --queries "$TPCH_QUERIES" \
    --result "$OUT/$1.json" --log-level default
}

check() { # [check_run.py arguments], for the current case
  local app; app=$(app_id "$name")
  if [ -z "$app" ]; then problem "never started an application"; return; fi
  python3 "$HERE/check_run.py" "$name" "$app" "$EVENTS" --log "$OUT/$name.log" "$@" || problem "telemetry"
}

# finished STATUS: the application must have run to its end. check_run.py can't tell: it only knows what
# Spark did, so a job that stopped halfway looks complete to it.
finished() { [ "$1" = 0 ] || problem "the application exited with $1"; }

# busy NAME: wait until the run has finished 200 tasks and the victim is running at least 2 more, so that
# a failure test interrupts real work. A fixed delay can fire before the first task and test nothing.
busy() {
  local ui app
  for _ in $(seq 1200); do
    ui=$(sed -n 's#.*Start Jetty \([^ ]*\) for SparkUI.*#http://\1#p' "$OUT/$1.log" 2>/dev/null | head -1)
    app=$(app_id "$1" 2>/dev/null)
    if [ -n "$ui" ] && [ -n "$app" ] &&
      curl -s -m 3 "$ui/api/v1/applications/$app/executors" | python3 -c '
import json, sys
try:
    executors = json.load(sys.stdin)
except ValueError:
    sys.exit(1)
done = sum(e["completedTasks"] for e in executors)
running = sum(e["activeTasks"] for e in executors if e["hostPort"].rsplit(":", 1)[0] == sys.argv[1])
if done < 200 or running < 2:
    sys.exit(1)
print(f"   {done} tasks done, {running} running on {sys.argv[1]}")' "$VICTIM_ADDRESS"; then return 0; fi
    sleep 0.25
  done
  echo "   $1 was never busy on $VICTIM_ADDRESS"; return 1
}

signal_executors() { # NAME SIGNAL: to this run's executor JVMs on the victim; its worker stays up
  "${SSH[@]}" "$VICTIM" bash -s "$(app_id "$1")" "$2" <<'REMOTE'
pids=$(pgrep -f "CoarseGrainedExecutorBackend.*--app-id $1 " | tr '\n' ' ')
echo "   SIG$2 to $(wc -w <<< "$pids") executors"
kill -s "$2" $pids
REMOTE
}

for case in "${cases[@]}"; do
  name=$prefix-$case
  problems=()
  echo "### $case"
  case $case in
    tpch)
      tpch "$name"; finished $?
      check ;;
    local)
      "$HERE/run_local.sh" "$name"; finished $?
      check --local --expect job-failed ;;
    spec)
      EXTRA_CONF="--conf spark.speculation=true --conf spark.speculation.interval=200ms --conf spark.speculation.multiplier=1.5 --conf spark.speculation.quantile=0.5" \
        "$HERE/run.sh" "$name" all "$HERE/jobs/speculation.py" "$SLOW_HOST"; finished $?
      check --expect task-killed ;;
    decom)
      EXTRA_CONF="--conf spark.decommission.enabled=true --conf spark.storage.decommission.enabled=true --conf spark.storage.decommission.shuffleBlocks.enabled=true" \
        tpch "$name" &
      run=$!
      { busy "$name" && signal_executors "$name" PWR; } || problem "the signal was not sent"
      wait $run; finished $?
      check --expect decommissioned ;;
    term)
      tpch "$name" &
      run=$!
      { busy "$name" && kill -TERM "$(driver_pid "$name")"; } || problem "the signal was not sent"
      wait $run && problem "the application finished in spite of SIGTERM"
      check --expect interrupted ;;
    kill)
      tpch "$name" &
      run=$!
      { busy "$name" && signal_executors "$name" KILL; } || problem "the signal was not sent"
      wait $run; finished $?
      check --expect task-lost ;;
    tpcds)
      # shellcheck disable=SC2086
      "$HERE/run.sh" "$name" stages "$HERE/jobs/tpcds.py" "$TPCDS_DATA" "$TPCDS_QUERIES" 2 "$OUT/$name.json" \
        ${TPCDS_KNOWN_FAILURES:-}; finished $?
      grep "^pass" "$OUT/$name.log"
      check --granularity stages
      python3 "$HERE/check_fingerprints.py" "$name" ;;
    *)
      problem "no such case" ;;
  esac
  if [ ${#problems[@]} -gt 0 ]; then failed+=("$name"); fi
done
echo "### ${#failed[@]} of ${#cases[@]} did not pass${failed[*]:+: ${failed[*]}}"
exit ${#failed[@]}
