#!/bin/bash
# run.sh NAME GRANULARITY JOB [ARGS...]: submit JOB to the cluster with Flare and wait for it.
#
# NAME must be new. The driver reports as NAME-driver and the executors as NAME-executor.
# Refuses to start unless every worker has the same Flare and agent JARs as this node.
# Stops the run after MAX_REMOVED executor deaths (default 15): Spark relaunches failing executors
# without limit, which can fill a worker's disk in minutes.
# EXTRA_CONF holds more spark-submit arguments. Output goes to out/NAME.log.
set -u
source "$(dirname "$0")/common.sh"
name=$1; granularity=$2; shift 2
new_run "$name"

want=$(sha256sum "$FLARE_JAR" "$AGENT_JAR" | cut -c1-64)
if [ "$(wc -l <<< "$want")" != 2 ]; then echo "REFUSED: $FLARE_JAR or $AGENT_JAR is missing here"; exit 2; fi
for worker in "${WORKERS[@]}"; do
  got=$("${SSH[@]}" "$worker" "sha256sum '$FLARE_JAR' '$AGENT_JAR'" 2>/dev/null < /dev/null | cut -c1-64)
  if [ "$got" != "$want" ]; then echo "REFUSED: a JAR is missing or different on $worker"; exit 2; fi
done

log=$OUT/$name.log
: > "$log"
# shellcheck disable=SC2086
"${SUBMIT[@]}" --name "$name" "${SIZE[@]}" \
  --conf "spark.driver.extraJavaOptions=$(java_options "$name-driver" "$granularity")" \
  --conf "spark.executor.extraJavaOptions=$(java_options "$name-executor" "$granularity")" \
  --conf spark.plugins=io.flare.spark.plugin.FlareSparkPlugin \
  --conf "spark.driver.extraClassPath=$FLARE_JAR" --conf "spark.executor.extraClassPath=$FLARE_JAR" \
  --conf spark.eventLog.enabled=true --conf "spark.eventLog.dir=file://$EVENTS" --conf spark.eventLog.compress=false \
  ${EXTRA_CONF:-} "$@" > "$log" 2>&1 < /dev/null &
submit=$!
echo "$submit" > "$OUT/$name.pid"  # for driver_pid
while kill -0 $submit 2>/dev/null; do
  removed=$(grep -c "StandaloneSchedulerBackend: Executor .* removed: " "$log")
  if [ "${removed:-0}" -gt "${MAX_REMOVED:-15}" ]; then
    echo "STOPPED $name: $removed executors died. $(grep -om1 "removed: .*" "$log" | cut -c1-200)"
    pid=$(driver_pid "$name"); [ -n "$pid" ] && kill -TERM "$pid"
    wait $submit; exit 3
  fi
  sleep 1
done
wait $submit; status=$?
echo "$name exited with $status, $(app_id "$name")"
exit $status
