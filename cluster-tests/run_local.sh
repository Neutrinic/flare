#!/bin/bash
# run_local.sh NAME: jobs/local.scala in local mode with Flare, where one JVM is driver and executor.
# One of its jobs fails on purpose. Output goes to out/NAME.log.
set -u
source "$(dirname "$0")/common.sh"
name=$1
new_run "$name"
# An empty configuration directory, so the cluster's spark-defaults.conf does not apply.
mkdir -p "$OUT/empty-conf"
SPARK_CONF_DIR=$OUT/empty-conf "$SPARK_HOME/bin/spark-shell" --master "local[2]" --name "$name" \
  --conf "spark.driver.extraJavaOptions=$(java_options "$name" all)" \
  --conf spark.plugins=io.flare.spark.plugin.FlareSparkPlugin --conf "spark.driver.extraClassPath=$FLARE_JAR" \
  --conf spark.eventLog.enabled=true --conf "spark.eventLog.dir=file://$EVENTS" --conf spark.eventLog.compress=false \
  --conf spark.ui.enabled=false < "$HERE/jobs/local.scala" > "$OUT/$name.log" 2>&1
status=$?
echo "$name exited with $status, $(app_id "$name")"
exit $status
