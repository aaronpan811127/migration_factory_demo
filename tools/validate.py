#!/usr/bin/env python3
"""Validate a converted wave: static checks, two isolated runs, reconciliation against the baseline.

Usage: python3 tools/validate.py N [--rebuild] [--mode sim]
Writes out/validation/waveN.json and out/recon/waveN_attempt<k>.json. Exit 0 = pass.
"""
import argparse
import glob
import json
import os
import re
import sys

from common import check_mode, dump, fresh_copy, load, p, rebuild_sources, run_reconcile, source_drift, wave_tables
import dbx_sim

PH_RE = re.compile(r"\{\{\s*(\w+)\s*\}\}")
TALEND_RE = re.compile(r"\$\{|\bcontext\.\w+|TalendDate|globalMap")


def static_checks(n, inv, plan):
    checks = []

    def add(name, ok, detail=""):
        checks.append({"check": name, "ok": bool(ok), "detail": detail})

    job_path = p("databricks", "jobs", f"wave{n}.json")
    if not os.path.exists(job_path):
        add("job_json_exists", False, job_path)
        return checks, None
    job = json.load(open(job_path))
    log = load("waves", f"wave{n}", "conversion_log.json")
    add("conversion_self_checks", log["status"] == "ok", log.get("errors"))
    tasks = {t["task_key"]: t for t in job["tasks"]}
    scope = [j for w in plan["waves"][:n] for j in w["jobs"]]
    add("every_job_has_task", set(scope) == set(tasks), sorted(set(scope) ^ set(tasks)))
    bad_dep = [k for k, t in tasks.items()
               if {d["task_key"] for d in t["depends_on"]} != set(inv["jobs"][k]["depends_on_jobs"])]
    add("depends_on_matches_lineage", not bad_dep, bad_dep)
    declared = {x["name"] for x in job.get("parameters", [])}
    issues = []
    for k in plan["waves"][n - 1]["jobs"]:
        sql = open(p("waves", f"wave{n}", "sql", f"{k}.sql")).read()
        if not sql.strip():
            issues.append(f"{k}: empty SQL")
        if TALEND_RE.search(sql):
            issues.append(f"{k}: Talend syntax {TALEND_RE.search(sql).group(0)}")
        args = " ".join(tasks[k]["spark_python_task"]["parameters"])
        for ph in set(PH_RE.findall(sql)):
            if f"--param {ph}={{{{job.parameters.{ph}}}}}" not in args or ph not in declared:
                issues.append(f"{k}: parameter {ph} not mapped/declared")
        if re.search(r"^\s*GRANT\b", sql, re.I | re.M):
            issues.append(f"{k}: GRANT left in task SQL")
        if any(c["component"] == "tJava" for c in inv["jobs"][k]["components"]) and "--audit" not in args:
            issues.append(f"{k}: tJava audit not mapped")
    add("sql_parameters_and_risks", not issues, issues)
    final = n == len(plan["waves"])
    add("schedule_only_on_final_wave", ("schedule" in job) == final, job.get("schedule"))
    return checks, job


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("wave", type=int)
    ap.add_argument("--rebuild", action="store_true")
    ap.add_argument("--mode", default="sim")
    ap.add_argument("--env")
    a = ap.parse_args()
    check_mode(a.mode)
    n = a.wave
    inv, plan = load("out", "discovery", "inventory.json"), load("out", "waves", "wave_plan.json")
    if a.rebuild or not os.path.exists(p("sim", "snowflake.db")):
        rebuild_sources()
    drift = source_drift()
    checks, job = static_checks(n, inv, plan)
    prev = sorted(glob.glob(p("out", "recon", f"wave{n}_attempt*.json")),
                  key=lambda x: int(re.search(r"attempt(\d+)", x).group(1)))
    k = len(prev) + 1
    report_path = p("out", "recon", f"wave{n}_attempt{k}.json")
    runs, recon = [], None
    if drift:
        recon = {"passed": False, "failing_set": [f"{t}:source" for t in drift],
                 "failures": [{"table": t, "level": "source", "signature": "source_mismatch", "self_correctable": False,
                               "fix_target": "escalate"} for t in drift]}
        dump(recon, "out", "recon", f"wave{n}_attempt{k}.json")
    elif job is not None:
        dbs = [fresh_copy(p("sim", f"wave{n}_validate_run{i}.db")) for i in (1, 2)]
        for db in dbs:
            r = dbx_sim.run_now(job, db, log=lambda m: None, working_wave=n)
            runs.append({"db": os.path.relpath(db, p()), "state": r["state"], "duration_seconds": r["duration_seconds"],
                         "tasks": [{"task_key": t["task_key"], "state": t["state"], "attempts": t["attempts"]} for t in r["tasks"]]})
        tables = wave_tables(plan, n)
        _, recon = run_reconcile(dbs[0], tables, report_path, rerun_db=dbs[1],
                                 previous=prev[-1] if prev else None, wave=n)
    passed = all(c["ok"] for c in checks) and all(r["state"] == "SUCCESS" for r in runs) and bool(runs) \
        and recon is not None and recon["passed"]
    out = {"wave": n, "attempt": k, "static_checks": checks, "runs": runs, "source_drift": drift,
           "recon_report": os.path.relpath(report_path, p()),
           "failing_set": recon["failing_set"] if recon else None,
           "escalations": [f for f in (recon or {}).get("failures", []) if not f.get("self_correctable")],
           "passed": passed}
    dump(out, "out", "validation", f"wave{n}.json")
    for c in checks:
        print(f"{'ok ' if c['ok'] else 'FAIL'} {c['check']} {c['detail'] if not c['ok'] else ''}")
    for r in runs:
        print(f"run {r['db']}: {r['state']}")
    print(f"wave {n} attempt {k}: {'PASS' if passed else 'FAIL'} failing={out['failing_set']}")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
