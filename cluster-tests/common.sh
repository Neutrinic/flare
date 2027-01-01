# Sourced by the other scripts: loads cluster.env and holds what they share.
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CONFIG=${CONFIG:-$HERE/cluster.env}
if [ ! -f "$CONFIG" ]; then echo "No $CONFIG. Copy cluster.env.example to cluster.env and edit it."; exit 2; fi
# shellcheck disable=SC1090
source "$CONFIG"
for setting in FLARE_JAR AGENT_JAR OTLP GRAFANA EVENTS; do
  if [ -z "${!setting:-}" ]; then echo "$setting is not set in $CONFIG"; exit 2; fi
done
export GRAFANA TEMPO_UID PROMETHEUS_UID
OUT=${OUT:-$HERE/out}
mkdir -p "$OUT"

# new_run NAME: refuse a name that has been used. Metrics are looked up by service name, so a second
# run under one name doubles every count.
new_run() {
  if [ -e "$OUT/$1.log" ]; then echo "REFUSED: $OUT/$1.log exists. Use a new name for every run."; exit 2; fi
}

# java_options SERVICE GRANULARITY: the JVM options that attach the agent and Flare.
java_options() {
  echo "-javaagent:$AGENT_JAR -Dotel.javaagent.extensions=$FLARE_JAR -Dotel.exporter.otlp.endpoint=$OTLP" \
    "-Dotel.exporter.otlp.protocol=http/protobuf -DFLARE_TRACE_GRANULARITY=$2 -Dotel.service.name=$1"
}

app_id() { grep -oEm1 '(app|local)-[0-9]+(-[0-9]+)?' "$OUT/$1.log"; }

# driver_pid NAME: the spark-submit JVM of a run.
driver_pid() { pgrep -f "deploy.SparkSubmit .*--name $1 " | head -1; }
