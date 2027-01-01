"""Reads back what a run exported: spans from Tempo and metrics from Prometheus, through Grafana."""
import base64
import json
import os
import time
import urllib.parse
import urllib.request

GRAFANA = os.environ.get("GRAFANA", "http://localhost:3000").rstrip("/") + "/api/datasources/proxy/uid"
TEMPO = os.environ.get("TEMPO_UID") or "tempo"
PROMETHEUS = os.environ.get("PROMETHEUS_UID") or "prometheus"
HOURS = 3  # how far back to look, so check a run soon after it ends


def _get(path, **query):
    request = urllib.request.Request(f"{GRAFANA}/{path}?{urllib.parse.urlencode(query)}",
                                     headers={"Accept": "application/json"})
    with urllib.request.urlopen(request, timeout=120) as response:
        return json.load(response)


def _attributes(holder):
    """OTLP attributes as a dict. Integers arrive as JSON strings and stay strings."""
    return {a["key"]: next(iter(a["value"].values()), None) for a in holder.get("attributes", [])}


def _hex(span_id):
    return base64.b64decode(span_id).hex() if span_id else ""


def metric(query):
    """{label values joined with ",": value} for an instant query. WINDOW in it becomes the look-back."""
    found = _get(f"{PROMETHEUS}/api/v1/query", query=query.replace("WINDOW", f"{HOURS}h"))
    return {",".join(r["metric"].values()): float(r["value"][1]) for r in found["data"]["result"]}


def application_traces(service):
    """Ids of the traces that hold a spark.application span of this service."""
    now = int(time.time())
    query = f'{{resource.service.name="{service}" && name="spark.application"}}'
    found = _get(f"{TEMPO}/api/search", q=query, start=now - HOURS * 3600, end=now, limit=5)
    return [t["traceID"] for t in found.get("traces") or []]


def spans(trace_id):
    """Every span of a trace, as dicts. `kind` is the name without its number: spark.job.12 -> spark.job."""
    result = []
    for batch in _get(f"{TEMPO}/api/traces/{trace_id}")["batches"]:
        resource = _attributes(batch["resource"])
        for scope in batch["scopeSpans"]:
            for s in scope["spans"]:
                name = s["name"]
                head, _, tail = name.rpartition(".")
                result.append({
                    "kind": head if tail.isdigit() else name,
                    "id": _hex(s["spanId"]), "parent": _hex(s.get("parentSpanId")),
                    "start": int(s["startTimeUnixNano"]),
                    "error": s.get("status", {}).get("code") in (2, "STATUS_CODE_ERROR"),
                    "attributes": _attributes(s), "resource": resource,
                })
    return result
