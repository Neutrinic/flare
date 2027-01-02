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
# run under one name doubles every count. The name is also a file name and part of queries.
new_run() {
  if [[ ! $1 =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]]; then
    echo "REFUSED: '$1'. Use letters, digits, '.', '_' and '-' in a name."; exit 2
  fi
  if [ -e "$OUT/$1.log" ]; then echo "REFUSED: $OUT/$1.log exists. Use a new name for every run."; exit 2; fi
}

# java_options SERVICE GRANULARITY: the JVM options that attach the agent and Flare.
java_options() {
  echo "-javaagent:$AGENT_JAR -Dotel.javaagent.extensions=$FLARE_JAR -Dotel.exporter.otlp.endpoint=$OTLP" \
    "-Dotel.exporter.otlp.protocol=http/protobuf -DFLARE_TRACE_GRANULARITY=$2 -Dotel.service.name=$1"
}

app_id() { grep -oEm1 '(app|local)-[0-9]+(-[0-9]+)?' "$OUT/$1.log"; }

# driver_pid NAME: the spark-submit JVM of a run: the one that is, or descends from, the process run.sh
# started and recorded in out/NAME.pid. Not found by name, because this process gets killed and any other command line
# can hold the same name, even as an argument of its job.
driver_pid() {
  local submitted pid ancestor
  submitted=$(cat "$OUT/$1.pid" 2>/dev/null)
  [ -n "$submitted" ] || return 1
  for pid in $(pgrep -f 'org\.apache\.spark\.deploy\.SparkSubmit'); do
    [ "$(ps -o comm= -p "$pid")" = java ] || continue  # a wrapper's command line can name the class too
    ancestor=$pid
    while [ "${ancestor:-0}" -gt 1 ]; do
      if [ "$ancestor" = "$submitted" ]; then echo "$pid"; return 0; fi
      ancestor=$(ps -o ppid= -p "$ancestor" | tr -d ' ')
    done
  done
  return 1
}
