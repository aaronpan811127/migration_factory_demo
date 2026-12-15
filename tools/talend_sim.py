#!/usr/bin/env python3
"""Simulate Talend running SQL jobs (tSnowflakeRow, tJava audit, tRunJob) against the SQLite stand-in.

Usage: python3 tools/talend_sim.py <db> <inventory.json> <job> [<job> ...]
"""
import json
import os

import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import sfsim  # noqa: E402
import sqlutil  # noqa: E402


def substitute(sql, ctx):
    def rep(m):
        if m.group(1) not in ctx:
            raise KeyError(f"context.{m.group(1)} not defined")
        return str(ctx[m.group(1)])
    return sqlutil.CONTEXT_RE.sub(rep, sql)


def run_job(db, job, inventory, context=None, log=print):
    j = inventory["jobs"][job]
    ctx = dict(j.get("context", {}))
    ctx.update(context or {})
    t0 = time.time()
    results = []
    nb_line = {}
    for c in j["components"]:
        if c["type"] == "tSnowflakeRow":
            res = sfsim.execute_script(db, substitute(c["query"], ctx))
            nb_line[c["name"]] = sum(max(r["rowcount"], 0) for r in res)
            results += res
        elif c["type"] == "tJava":
            written = j["writes"][0] if j["writes"] else None
            rows = sfsim.scalar(db, f"SELECT COUNT(*) FROM {written}") if written else None
            log(f"AUDIT job={job} load_date={ctx.get('load_date')} rows={rows}")
        elif c["type"] == "tRunJob":
            results += run_job(db, c["process"], inventory, ctx, log)["statements"]
    return {"job": job, "status": "OK", "statements": results, "duration_s": round(time.time() - t0, 3)}


def run_jobs(db, jobs, inventory, context=None, log=print):
    """Run jobs sequentially (Talend's order). Returns per-job results; raises on the first error."""
    out = []
    for job in jobs:
        r = run_job(db, job, inventory, context, log)
        log(f"talend job={job} status=OK statements={len(r['statements'])} {r['duration_s']}s")
        out.append(r)
    return out


if __name__ == "__main__":
    if len(sys.argv) < 4:
        print(__doc__)
        sys.exit(2)
    inv = json.load(open(sys.argv[2]))
    run_jobs(sys.argv[1], sys.argv[3:], inv)
