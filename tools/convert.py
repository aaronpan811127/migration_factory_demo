#!/usr/bin/env python3
"""Base converter: one wave's Talend SQL jobs -> Databricks Jobs tasks, merged with frozen earlier waves.

Usage: python3 <copy of convert.py> N --frozen databricks/frozen --wave-dir waves/waveN --out databricks/jobs/waveN.json
       [--inventory out/discovery/inventory.json] [--plan out/waves/wave_plan.json] [--run-config out/run.json]

Each wave converts with its own copy of this file (waves/waveN/convert.py); fixes go into that copy.
Writes <wave-dir>/sql/<job>.sql, <wave-dir>/tasks.json, <wave-dir>/conversion_log.json and the merged job JSON.
Exits non-zero when a self-check fails (reasons in conversion_log.json).

Mapping rules:
  R1 tSnowflakeRow QUERY       -> statements, '--' comments stripped before splitting on ';'
  R2 ${context.x}              -> {{x}} in SQL + --param x={{job.parameters.x}}; job parameter x (Talend default)
  R3 lineage                   -> depends_on
  R4 tJava "[AUDIT]" println   -> --audit <job>
  R5 GRANT                     -> removed from task SQL, listed under grants_moved_to_iac
  R6 Quartz trigger            -> schedule on the final wave only (PAUSED until go-live)
"""
import argparse
import csv
import json
import os
import re
import sys

WS_ROOT = "/Workspace/Shared/talend_migration"
RUNNER = f"{WS_ROOT}/src/run_snowflake_sql.py"
CTX_RE = re.compile(r"\$\{context\.(\w+)\}")
TALEND_LEFT_RE = re.compile(r"\$\{|\bcontext\.\w+|TalendDate|globalMap|\brow\d+\.")
AUDIT_RE = re.compile(r'System\.out\.println\("\[AUDIT\]')
GRANT_RE = re.compile(r"^\s*GRANT\b", re.I)
PH_RE = re.compile(r"\{\{\s*(\w+)\s*\}\}")
HANDLED = {"tSnowflakeConnection", "tSnowflakeRow", "tSnowflakeClose"}
ON_FAILURE = ["data-eng-oncall@example.com"]


def split_statements(sql):
    sql = re.sub(r"--[^\n]*", "", sql)
    return [s.strip() for s in sql.split(";") if s.strip()]


def convert_job(name, job, errors):
    stmts, grants, audit = [], [], False
    for c in job["components"]:
        comp = c["component"]
        if comp == "tJava":
            code = next((r.get("detail", "") for r in job["risks"] if r.get("unique_name") == c["unique_name"]), "")
            if AUDIT_RE.search(code):
                audit = True
            else:
                errors.append({"job": name, "check": "unhandled_component", "detail": f"{comp} {c['unique_name']}"})
        elif comp not in HANDLED:
            errors.append({"job": name, "check": "unhandled_component", "detail": f"{comp} {c['unique_name']}"})
    for q in job["sql"]:
        for st in split_statements(q["query"]):
            if GRANT_RE.match(st):
                grants.append(st)
                continue
            stmts.append(CTX_RE.sub(lambda m: "{{" + m.group(1) + "}}", st))
    if not stmts:
        errors.append({"job": name, "check": "empty_sql", "detail": "no statements after conversion"})
    sql = ";\n\n".join(stmts) + ";\n" if stmts else ""
    if TALEND_LEFT_RE.search(sql):
        errors.append({"job": name, "check": "talend_syntax_left", "detail": TALEND_LEFT_RE.search(sql).group(0)})
    params = sorted(set(PH_RE.findall(sql)))
    for p in params:
        if p not in job["context"]:
            errors.append({"job": name, "check": "undeclared_parameter", "detail": p})
    return sql, params, grants, audit


def task_for(name, wave, params, audit, depends):
    args = ["--sql-file", f"{WS_ROOT}/wave{wave}/sql/{name}.sql"]
    for p in params:
        args += ["--param", f"{p}={{{{job.parameters.{p}}}}}"]
    if audit:
        args += ["--audit", name]
    return {
        "task_key": name,
        "depends_on": [{"task_key": d} for d in sorted(depends)],
        "job_cluster_key": "single_node",
        "spark_python_task": {"python_file": RUNNER, "parameters": args},
        "libraries": [{"pypi": {"package": "snowflake-connector-python"}}],
        "max_retries": 1,
        "min_retry_interval_millis": 60000,
        "email_notifications": {"on_failure": ON_FAILURE},
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("wave", type=int)
    ap.add_argument("--frozen", default="databricks/frozen")
    ap.add_argument("--wave-dir", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--inventory", default="out/discovery/inventory.json")
    ap.add_argument("--plan", default="out/waves/wave_plan.json")
    ap.add_argument("--run-config", default="out/run.json")
    ap.add_argument("--schedules", default="talend_project/schedules.csv")
    a = ap.parse_args()
    inv = json.load(open(a.inventory))
    plan = json.load(open(a.plan))
    run = json.load(open(a.run_config))
    n = a.wave
    wave = plan["waves"][n - 1]
    final = n == len(plan["waves"])
    errors, frozen_tasks, frozen_params = [], [], {}

    for k in range(1, n):
        p = os.path.join(a.frozen, f"wave{k}", "tasks.json")
        if not os.path.exists(p):
            errors.append({"job": None, "check": "frozen_wave_missing", "detail": p})
            continue
        ft = json.load(open(p))
        frozen_tasks += ft["tasks"]  # merged as is
        frozen_params.update(ft.get("parameters", {}))

    os.makedirs(os.path.join(a.wave_dir, "sql"), exist_ok=True)
    tasks, all_params, wave_params, grants = [], dict(frozen_params), {}, {}
    for name in wave["jobs"]:
        job = inv["jobs"][name]
        sql, params, g, audit = convert_job(name, job, errors)
        with open(os.path.join(a.wave_dir, "sql", f"{name}.sql"), "w") as f:
            f.write(sql)
        for p in params:
            all_params[p] = wave_params[p] = job["context"][p]["default"]
        if g:
            grants[name] = g
        tasks.append(task_for(name, n, params, audit, job["depends_on_jobs"]))

    merged = frozen_tasks + tasks
    keys = {t["task_key"] for t in merged}
    for t in tasks:  # depends_on must equal lineage and point at migrated tasks
        want = set(inv["jobs"][t["task_key"]]["depends_on_jobs"])
        got = {d["task_key"] for d in t["depends_on"]}
        if want != got:
            errors.append({"job": t["task_key"], "check": "depends_on_mismatch", "detail": f"{sorted(got)} != {sorted(want)}"})
        for d in got - keys:
            errors.append({"job": t["task_key"], "check": "depends_on_mismatch", "detail": f"upstream {d} not migrated"})

    with open(os.path.join(a.wave_dir, "tasks.json"), "w") as f:
        json.dump({"wave": n, "jobs": wave["jobs"], "tasks": tasks,
                   "parameters": dict(sorted(wave_params.items())),
                   "grants_moved_to_iac": grants}, f, indent=2)

    job = {
        "name": f"factory-{run['run_id']}-wave{n}",
        "tags": {"factory_run": run["run_id"], "wave": str(n), "source": "talend"},
        "max_concurrent_runs": 1,
        "email_notifications": {"on_failure": ON_FAILURE},
        "parameters": [{"name": p, "default": str(v)} for p, v in sorted(all_params.items())],
        "job_clusters": [{"job_cluster_key": "single_node", "new_cluster": {
            "spark_version": "15.4.x-scala2.12", "node_type_id": "i3.xlarge", "num_workers": 0,
            "spark_conf": {"spark.databricks.cluster.profile": "singleNode", "spark.master": "local[*]"},
            "custom_tags": {"ResourceClass": "SingleNode"}}}],
        "tasks": merged,
    }
    if final:
        sched = next(csv.DictReader(open(a.schedules)), None)
        if sched:
            job["schedule"] = {"quartz_cron_expression": sched["cron_quartz"], "timezone_id": sched["timezone"],
                               "pause_status": "PAUSED"}
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    with open(a.out, "w") as f:
        json.dump(job, f, indent=2)

    log = {"wave": n, "jobs": wave["jobs"], "tasks": len(merged), "frozen_tasks": len(frozen_tasks),
           "parameters": sorted(all_params), "grants_moved_to_iac": grants,
           "status": "failed" if errors else "ok", "errors": errors}
    with open(os.path.join(a.wave_dir, "conversion_log.json"), "w") as f:
        json.dump(log, f, indent=2)
    print(f"wave {n}: {len(tasks)} tasks (+{len(frozen_tasks)} frozen) -> {a.out}; {len(errors)} self-check errors")
    for e in errors:
        print(f"  {e['check']}: {e['job']}: {e['detail']}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
