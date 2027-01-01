"""Report how stable and how distinct the SQL plan fingerprints of a run are.

    python3 check_fingerprints.py NAME

For a run that executed the same queries twice, each under its own job description, such as
jobs/tpcds.py with 2 passes. Lists the queries whose second pass had other fingerprints than the
first, and the fingerprints that different queries share. Both can be right: adaptive execution may
pick another plan, and two queries can have one plan. So this reports and does not pass or fail.
"""
import collections
import sys

import telemetry

name = sys.argv[1]
traces = telemetry.application_traces(f"{name}-driver")
if not traces:
    sys.exit(f"no trace for {name}-driver")
executions = sorted((s for s in telemetry.spans(traces[0]) if s["kind"] == "spark.sql"), key=lambda s: s["start"])
for key in ("spark.sql.plan.initial.fingerprint", "spark.sql.plan.fingerprint"):
    by_query, queries = collections.defaultdict(list), collections.defaultdict(set)
    for s in executions:
        query, fingerprint = s["attributes"].get("spark.sql.description"), s["attributes"].get(key)
        by_query[query].append(fingerprint)
        if fingerprint:
            queries[fingerprint].add(query)
    changed = []
    for query, prints in by_query.items():
        half = len(prints) // 2
        if collections.Counter(prints[:half]) != collections.Counter(prints[half:]):
            changed.append(query)
    missing = sum(f is None for prints in by_query.values() for f in prints)
    shared = [sorted(q) for q in queries.values() if len(q) > 1]
    print(f"{key}: {len(executions)} executions of {len(by_query)} descriptions, {missing} without one")
    print(f"   same in both passes: {len(by_query) - len(changed)}; changed: {changed}")
    print(f"   {len(queries)} distinct; shared by different queries: {shared}")
