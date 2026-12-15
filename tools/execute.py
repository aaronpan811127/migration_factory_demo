#!/usr/bin/env python3
"""Cut over a validated wave: deploy, retire the previous hybrid job, rewrite the Talend master,
run the hybrid nightly on the prod stand-in with monitoring and retries, reconcile end to end, freeze.

Usage: python3 tools/execute.py N [task_key ...] [--rebuild] [--prepare-only] [--mode sim]
  task_key ...    inject one transient fault on each task's first attempt (simulation only)
  --rebuild       recreate sim/snowflake.db and sim/prod_snowflake.db (frozen waves + Talend), reconcile
  --prepare-only  stop after the rebuild
"""
import argparse
import hashlib
import json
import os
import shutil
import sys
import time

from common import (PROD_DB, check_mode, dump, fresh_copy, load, p, rebuild_sources, run_reconcile, source_drift,
                    talend_remaining, all_tables)
import dbx_sim
import talend_sim


def hybrid_run(db, job, plan, inv, migrated, faults, monitor, log, working_wave=None):
    steps = []
    if job is not None:
        r = dbx_sim.run_now(job, db, fault_tasks=faults, monitor_log=monitor, log=log, working_wave=working_wave)
        steps.append({"type": "databricks_run_now", "job": job["name"], "result": r})
        if r["state"] != "SUCCESS":
            return steps, False
    rest = talend_remaining(plan, inv, migrated)
    if rest:
        res = talend_sim.run_jobs(db, rest, inv, log=log)
        steps.append({"type": "talend", "jobs": rest, "result": res})
    return steps, True


def prepare(n, plan, inv):
    rebuild_sources()
    drift = source_drift()
    if drift:
        print(f"source drift vs baseline: {drift} (not self-correctable)")
        return 2
    fresh_copy(PROD_DB)
    prev_job = json.load(open(p("databricks", "jobs", f"wave{n - 1}.json"))) if n > 1 else None
    _, ok = hybrid_run(PROD_DB, prev_job, plan, inv, n - 1, (), None, lambda m: None)
    rc, rep = run_reconcile(PROD_DB, all_tables(plan), p("out", "recon", f"wave{n}_prepare.json"))
    print(f"prod stand-in rebuilt (frozen waves 1..{n - 1} + Talend): {'reconciles' if rc == 0 and ok else 'MISMATCH'}")
    return 0 if rc == 0 and ok else 2


def sha(path):
    return hashlib.sha256(open(path, "rb").read()).hexdigest()


def freeze(n):
    src, dst = p("waves", f"wave{n}"), p("databricks", "frozen", f"wave{n}")
    if os.path.exists(dst):
        shutil.rmtree(dst)
    os.makedirs(dst)
    for name in ("convert.py", "sql", "tasks.json", "recon_overrides.json"):
        s = os.path.join(src, name)
        if os.path.isdir(s):
            shutil.copytree(s, os.path.join(dst, name))
        elif os.path.exists(s):
            shutil.copy(s, os.path.join(dst, name))
    files = {}
    for root, _, fs in os.walk(dst):
        for f in sorted(fs):
            fp = os.path.join(root, f)
            files[os.path.relpath(fp, dst)] = sha(fp)
    dump({"wave": n, "frozen_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "files": files},
         "databricks", "frozen", f"wave{n}", "MANIFEST.json")
    return files


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("wave", type=int)
    ap.add_argument("faults", nargs="*")
    ap.add_argument("--rebuild", action="store_true")
    ap.add_argument("--prepare-only", action="store_true")
    ap.add_argument("--mode", default="sim")
    ap.add_argument("--env")
    a = ap.parse_args()
    check_mode(a.mode)
    n = a.wave
    inv, plan = load("out", "discovery", "inventory.json"), load("out", "waves", "wave_plan.json")
    if a.rebuild or not os.path.exists(PROD_DB):
        rc = prepare(n, plan, inv)
        if rc or a.prepare_only:
            return rc
    run_cfg = load("out", "run.json")
    job = load("databricks", "jobs", f"wave{n}.json")
    final = n == len(plan["waves"])
    action, job_id = dbx_sim.create_or_reset(job)
    retired = dbx_sim.delete(f"factory-{run_cfg['run_id']}-wave{n - 1}") if n > 1 else None
    entry = inv["entry_job"]
    hybrid = {"master": entry, "wave": n, "talend_trigger": "disabled" if final else "enabled",
              "sequence": [{"type": "databricks_run_now", "job_name": job["name"], "job_id": job_id,
                            "replaces_tRunJobs": [j for w in plan["waves"][:n] for j in w["jobs"]]}] +
                          [{"type": "tRunJob", "job": j} for j in talend_remaining(plan, inv, n)],
              "schedule_owner": "databricks" if final else "talend"}
    dump(hybrid, "talend_project", "hybrid", f"{entry}_wave{n}.json")
    monitor = p("out", "runs", f"wave{n}_monitor.log")
    os.makedirs(os.path.dirname(monitor), exist_ok=True)
    open(monitor, "w").close()
    t0 = time.time()
    steps, ok = hybrid_run(PROD_DB, job, plan, inv, n, a.faults, monitor, print, working_wave=n)
    run = {"wave": n, "deploy": {"action": action, "job_id": job_id, "job_name": job["name"],
                                 "retired_job_id": retired}, "injected_faults": a.faults,
           "state": "SUCCESS" if ok else "FAILED", "duration_seconds": round(time.time() - t0, 3), "steps": steps}
    dump(run, "out", "runs", f"wave{n}_run.json")
    if not ok:
        print("hybrid run FAILED")
        return 1
    rc, rep = run_reconcile(PROD_DB, all_tables(plan), p("out", "recon", f"wave{n}_e2e.json"))
    if rc:
        print("end-to-end reconciliation FAILED (not self-corrected after cutover)")
        return 1
    files = freeze(n)
    print(f"wave {n}: {action} job {job_id}, run SUCCESS in {run['duration_seconds']}s, e2e reconciled, froze {len(files)} files")
    return 0


if __name__ == "__main__":
    sys.exit(main())
