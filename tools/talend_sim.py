#!/usr/bin/env python3
"""Run Talend jobs as Talend does: sequentially, substituting ${context.x} with context defaults.

Usage (library): run_jobs(db, job_names, inventory, context=None, log=print)
CLI: python3 tools/talend_sim.py <db> <inventory.json> <job> [<job> ...]
"""
import json
import re
import sys
import time

sys.path.insert(0, __import__("os").path.dirname(__file__))
import sfsim  # noqa: E402

CTX_RE = re.compile(r"\$\{context\.(\w+)\}")


def render(query, ctx):
    def sub(m):
        if m.group(1) not in ctx:
            raise KeyError(f"context.{m.group(1)} undefined")
        return str(ctx[m.group(1)])
    return CTX_RE.sub(sub, query)


def run_job(db, name, inventory, context=None, log=print):
    job = inventory["jobs"][name]
    ctx = {k: v["default"] for k, v in job["context"].items()}
    ctx.update(context or {})
    t0 = time.time()
    for unique in job["execution_order"] or [c["unique_name"] for c in job["components"]]:
        comp = next(c for c in job["components"] if c["unique_name"] == unique)
        if comp["component"] == "tSnowflakeRow":
            q = next(s["query"] for s in job["sql"] if s["component"] == unique)
            sfsim.execute_sql(db, render(q, ctx), log=log)
        elif comp["component"] == "tJava":
            log(f"[AUDIT] {name} loaded (tJava)")
        elif comp["component"] == "tRunJob":
            raise ValueError("orchestrators must be flattened before run_jobs")
    return {"job": name, "status": "SUCCESS", "seconds": round(time.time() - t0, 3)}


def run_jobs(db, names, inventory, context=None, log=print):
    results = []
    for n in names:
        r = run_job(db, n, inventory, context, log)
        log(f"talend: {n} {r['status']} ({r['seconds']}s)")
        results.append(r)
    return results


if __name__ == "__main__":
    inv = json.load(open(sys.argv[2]))
    run_jobs(sys.argv[1], sys.argv[3:], inv)
