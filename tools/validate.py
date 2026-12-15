#!/usr/bin/env python3
"""Validate wave N: static checks, two runs in isolated copies, reconciliation against the baseline.

Usage: python3 tools/validate.py N [--rebuild] [--attempt K]
Writes out/validation/waveN.json and out/recon/waveN_attempt<K>.json (K = previous attempt + 1).
Reconciles wave N's tables and every earlier wave's (which must be unchanged). Exit 0 = pass.
"""
import argparse
import glob
import json
import os
import re
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import factory as F  # noqa: E402
import reconcile as recon  # noqa: E402
import sfsim  # noqa: E402
import sqlutil  # noqa: E402


def static_checks(n):
    inv, w = F.inv(), F.wave(n)
    checks = []

    def check(name, ok, detail=""):
        checks.append({"name": name, "ok": bool(ok), "detail": detail})
    job_path = F.P("databricks", "jobs", f"wave{n}.json")
    if not os.path.exists(job_path):
        check("job_definition_exists", False, job_path)
        return checks, None
    job = F.load(job_path)
    keys = [t["task_key"] for t in job["tasks"]]
    expected = F.jobs_through(n)
    check("tasks_exist", sorted(keys) == sorted(expected),
          f"missing {sorted(set(expected) - set(keys))}, extra {sorted(set(keys) - set(expected))}")
    check("unique_task_keys", len(keys) == len(set(keys)))
    log_path = F.P("waves", f"wave{n}", "conversion_log.json")
    if os.path.exists(log_path):
        cl = F.load(log_path)
        check("conversion_self_checks", cl.get("ok"), "; ".join(c["detail"] for c in cl["checks"] if not c["ok"]))
    else:
        check("conversion_self_checks", False, "conversion_log.json missing")
    params = {p["name"] for p in job.get("parameters", [])}
    for t in job["tasks"]:
        k = t["task_key"]
        deps = {d["task_key"] for d in t.get("depends_on", [])}
        need = {d for d in inv["lineage"]["depends_on"][k] if d in keys}
        check(f"lineage:{k}", deps == need, f"depends_on {sorted(deps)} vs lineage {sorted(need)}")
        sql_file = os.path.basename(t["spark_python_task"]["parameters"][1])
        found = [os.path.join(d, sql_file) for d in F.sql_dirs(n) if os.path.exists(os.path.join(d, sql_file))]
        if not found:
            check(f"sql_file:{k}", False, f"{sql_file} not found")
            continue
        body = sqlutil.strip_comments(open(found[0]).read())
        check(f"sql_not_empty:{k}", sqlutil.split_statements(body))
        left = [s for s in ("${context.", "tRunJob", "globalMap") if s in body]
        check(f"no_talend_syntax:{k}", not left, str(left))
        used = set(sqlutil.PARAM_RE.findall(body))
        tp = t["spark_python_task"]["parameters"]
        passed = {p.split("=", 1)[0] for p in tp if "=" in p and not p.startswith("--")}
        refs = set(re.findall(r"\{\{job\.parameters\.(\w+)\}\}", " ".join(tp)))
        check(f"params_declared:{k}", used <= passed and refs <= params,
              f"used {sorted(used)}, passed {sorted(passed)}, job params {sorted(params)}")
        j = inv["jobs"][k]
        if any(c["type"] == "tJava" for c in j["components"]):
            check(f"risk_tjava_audit:{k}", "--audit" in tp)
        if any(r["type"] == "grant_in_sql" for r in j["risks"]):
            check(f"risk_grant_kept:{k}", re.search(r"^\s*GRANT\b", body, re.M | re.I),
                  "GRANT kept in SQL (no-op in sim; IaC at go-live)")
    if w["final"]:
        sched = inv.get("schedule")
        s = job.get("schedule", {})
        check("schedule_mapped_final", s.get("quartz_cron_expression") == sched["cron_quartz"]
              and s.get("timezone_id") == sched["timezone"], json.dumps(s))
    else:
        check("no_schedule_before_final", "schedule" not in job, "hybrid waves are triggered by Talend run-now")
    for k in range(1, n):
        man = F.P("databricks", "frozen", f"wave{k}", "MANIFEST.json")
        if not os.path.exists(man):
            check(f"frozen_wave{k}_manifest", False, "MANIFEST.json missing")
            continue
        m = F.load(man)
        bad = [f for f, h in m["files"].items()
               if F.sha256(F.P("databricks", "frozen", f"wave{k}", f)) != h]
        check(f"frozen_wave{k}_unchanged", not bad, f"changed: {bad}")
        ft = F.load(F.P("databricks", "frozen", f"wave{k}", "tasks.json"))
        merged = [t for t in job["tasks"] if t["task_key"] in {x["task_key"] for x in ft}]
        check(f"frozen_wave{k}_tasks_merged_unchanged",
              json.dumps(sorted(merged, key=lambda t: t["task_key"]), sort_keys=True) ==
              json.dumps(sorted(ft, key=lambda t: t["task_key"]), sort_keys=True))
    return checks, job


def next_attempt(n):
    prev = sorted(glob.glob(F.P("out", "recon", f"wave{n}_attempt*.json")),
                  key=lambda p: int(re.search(r"attempt(\d+)", p).group(1)))
    return (int(re.search(r"attempt(\d+)", prev[-1]).group(1)) + 1 if prev else 1), (prev[-1] if prev else None)


def main(argv):
    ap = argparse.ArgumentParser()
    ap.add_argument("wave", type=int)
    ap.add_argument("--rebuild", action="store_true")
    ap.add_argument("--attempt", type=int)
    a = ap.parse_args(argv)
    n = a.wave
    if a.rebuild or not os.path.exists(F.SIM_DB):
        rb = F.rebuild(n)
        if not rb["ok"]:
            print("rebuild does not reconcile: not self-correctable, escalate")
            return 3
    attempt, previous = next_attempt(n)
    if a.attempt:
        attempt = a.attempt
    checks, job = static_checks(n)
    runs = []
    tmp = tempfile.mkdtemp()
    db1, db2 = os.path.join(tmp, "run1.db"), os.path.join(tmp, "run2.db")
    report = None
    if job is not None:
        shutil.copy(F.SIM_DB, db1)
        r1 = F.run_job_settings(job, db1, F.sql_dirs(n))
        shutil.copy(db1, db2)
        r2 = F.run_job_settings(job, db2, F.sql_dirs(n))
        for label, r, db in (("run1", r1, db1), ("run2_rerun", r2, db2)):
            written = {t: sfsim.fingerprint(db, t) for t in F.wave(n)["tables"]}
            runs.append({"run": label, "result_state": r["state"]["result_state"], "duration_ms": r["run_duration_ms"],
                         "tasks": {t["task_key"]: t["result_state"] for t in r["tasks"]},
                         "errors": {t["task_key"]: t["attempts"][-1].get("error") for t in r["tasks"]
                                    if t["result_state"] != "SUCCESS" and t["attempts"]},
                         "wave_tables_rows": {t: fp.get("row_count") for t, fp in written.items()}})
        check_ok = all(r["result_state"] == "SUCCESS" for r in runs)
        checks.append({"name": "runs_succeeded", "ok": check_ok, "detail": json.dumps([r["errors"] for r in runs])})
        no_write = [t for t, c in runs[0]["wave_tables_rows"].items() if not c]
        checks.append({"name": "success_wrote_tables", "ok": not no_write, "detail": f"empty/missing: {no_write}"})
        ov = F.P("waves", f"wave{n}", "recon_overrides.json")
        report = recon.reconcile(db1, F.spec(), F.BASELINE, F.tables_through(n), rerun_db=db2, previous=previous,
                                 frozen_tables=F.tables_through(n - 1), mode="wave",
                                 overrides=F.load(ov) if os.path.exists(ov) else None)
        report["attempt"] = attempt
        F.dump(report, F.P("out", "recon", f"wave{n}_attempt{attempt}.json"))
    shutil.rmtree(tmp, ignore_errors=True)
    static_ok = all(c["ok"] for c in checks)
    ok = static_ok and report is not None and report["ok"]
    out = {"wave": n, "attempt": attempt, "ok": ok, "static_ok": static_ok,
           "failed_checks": [c for c in checks if not c["ok"]], "checks": checks, "runs": runs,
           "reconcile_report": f"out/recon/wave{n}_attempt{attempt}.json" if report else None,
           "failing_set": report["failing_set"] if report else None,
           "failing_count": report["failing_count"] if report else None,
           "progress_vs_previous": report["progress_vs_previous"] if report else None,
           "next_failure": next((f for f in report["failures"]), None) if report else None}
    F.dump(out, F.P("out", "validation", f"wave{n}.json"))
    for c in checks:
        if not c["ok"]:
            print(f"FAIL {c['name']}: {c['detail']}")
    if report:
        for r in report["tables"]:
            print(f"{r['status'].upper():4} {r['table']:22} " + " ".join(f"{k}={v}" for k, v in r["levels"].items()))
        for f in report["failures"]:
            print(f"  -> {f['table']} {f['level']} {f['signature']}: {f['likely_cause']} [fix: {f['fix_target']}]"
                  f"{'' if f['self_correctable'] else ' NOT SELF-CORRECTABLE'}")
    print(f"validate wave {n} attempt {attempt}: {'PASS' if ok else 'FAIL'} "
          f"(static {sum(c['ok'] for c in checks)}/{len(checks)}, failing {out['failing_count']})")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
