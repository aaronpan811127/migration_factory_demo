#!/usr/bin/env python3
"""Convert one wave of Talend jobs into Databricks Workflows tasks, merged with frozen earlier waves.

Usage:
  convert.py N --frozen databricks/frozen --wave-dir waves/waveN --out databricks/jobs/waveN.json
             [--inventory out/discovery/inventory.json] [--plan out/waves/wave_plan.json]
  convert.py N --frozen databricks/frozen --compare-frozen      # dry run on frozen waves (backport candidates)

Writes waves/waveN/sql/<job>.sql, waves/waveN/tasks.json, waves/waveN/conversion_log.json and the
merged job definition. Frozen tasks (databricks/frozen/wave1..N-1/tasks.json) are merged unchanged and
never regenerated. Exits non-zero when a self-check fails (reasons in conversion_log.json).
"""
import argparse
import difflib
import hashlib
import json
import os
import re
import sys
import tempfile



def _find_tools():
    """tools/ of the repo, whether this file is tools/convert.py or a wave copy (waves/waveN, frozen/waveN)."""
    d = os.path.dirname(os.path.abspath(__file__))
    for _ in range(5):
        if os.path.exists(os.path.join(d, "tools", "sqlutil.py")):
            return os.path.join(d, "tools")
        if os.path.exists(os.path.join(d, "sqlutil.py")):
            return d
        d = os.path.dirname(d)
    return os.path.join(os.getcwd(), "tools")


sys.path.insert(0, _find_tools())
import sqlutil  # noqa: E402

WORKSPACE = "/Workspace/Shared/talend_migration"
RUNNER = f"{WORKSPACE}/src/run_snowflake_sql.py"
CLUSTER_KEY = "single_node"
ON_FAILURE_EMAIL = "data-platform-oncall@example.com"
JOB_CLUSTER = {
    "job_cluster_key": CLUSTER_KEY,
    "new_cluster": {
        "spark_version": "15.4.x-scala2.12",
        "node_type_id": "i3.xlarge",
        "num_workers": 0,
        "data_security_mode": "SINGLE_USER",
        "spark_conf": {"spark.databricks.cluster.profile": "singleNode", "spark.master": "local[*, 4]"},
        "custom_tags": {"ResourceClass": "SingleNode", "project": "talend_migration"},
    },
}


class Handlers:
    """Component handlers. Each returns a fragment the task builder consumes."""

    def tSnowflakeConnection(self, c, job):
        return {"connection": "secret_scope:snowflake"}

    def tSnowflakeClose(self, c, job):
        return {}

    def tSnowflakeRow(self, c, job):
        return {"sql": c["query"]}

    def tJava(self, c, job):
        code = c.get("code", "")
        if "AUDIT" in code and "println" in code:
            return {"audit": True}
        raise ConversionError(f"{job}: tJava {c['name']} is not an audit print; needs manual conversion")

    def tRunJob(self, c, job):
        raise ConversionError(f"{job}: tRunJob {c['name']} inside a SQL job is not supported")


class ConversionError(Exception):
    pass


def emit_sql(job, parts, j):
    """SQL emission: each tSnowflakeRow query becomes one or more statements, ; terminated."""
    header = (f"-- Converted from Talend job {job} ({j['file']})\n"
              f"-- Components: {', '.join(c['type'] for c in j['components'])}\n")
    stmts = []
    for q in parts:
        stmts += sqlutil.split_statements(q)
    body = ";\n\n".join(stmts)
    body = sqlutil.CONTEXT_RE.sub(lambda m: "{{" + m.group(1) + "}}", body)  # parameter mapping
    return header + "\n" + body + (";\n" if body else "")


def sha256_file(p):
    with open(p, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def load_frozen(frozen_dir, n):
    tasks, sources = [], []
    for k in range(1, n):
        p = os.path.join(frozen_dir, f"wave{k}", "tasks.json")
        if not os.path.exists(p):
            raise ConversionError(f"frozen wave {k} missing: {p}")
        with open(p) as f:
            tasks += json.load(f)
        sources.append(p)
    return tasks, sources


def build_task(job, frag, j, depends):
    params = ["--sql-file", f"{WORKSPACE}/sql/{job}.sql", "--secret-scope", "snowflake", "--job-name", job]
    for x in j["context_used"]:
        params += ["--param", f"{x}={{{{job.parameters.{x}}}}}"]
    if frag.get("audit"):
        params.append("--audit")
    t = {
        "task_key": job,
        "description": f"Talend job {job} (Snowflake SQL)",
        "job_cluster_key": CLUSTER_KEY,
        "spark_python_task": {"python_file": RUNNER, "parameters": params},
        "libraries": [{"pypi": {"package": "snowflake-connector-python"}}],
        "max_retries": 1,
        "min_retry_interval_millis": 60000,
        "retry_on_timeout": False,
        "timeout_seconds": 3600,
        "email_notifications": {"on_failure": [ON_FAILURE_EMAIL]},
    }
    if depends:
        t["depends_on"] = [{"task_key": d} for d in sorted(depends)]
    return t


def convert_jobs(jobs, inv, all_task_jobs, wave_dir, log):
    """Convert jobs into wave_dir/sql + task dicts. all_task_jobs: every job in the merged job."""
    os.makedirs(os.path.join(wave_dir, "sql"), exist_ok=True)
    h = Handlers()
    producers = {t: ps for t, ps in inv["lineage"]["producers"].items()}
    tasks = []
    for job in jobs:
        j = inv["jobs"][job]
        frag = {"sql": [], "audit": False}
        handled = []
        for c in j["components"]:
            fn = getattr(h, c["type"], None)
            if fn is None:
                log["checks"].append({"name": "handler", "ok": False, "job": job,
                                      "detail": f"no handler for {c['type']} ({c['name']})"})
                continue
            try:
                r = fn(c, job)
            except ConversionError as e:
                log["checks"].append({"name": "handler", "ok": False, "job": job, "detail": str(e)})
                continue
            if "sql" in r:
                frag["sql"].append(r["sql"])
            frag["audit"] |= bool(r.get("audit"))
            handled.append(c["type"])
        sql = emit_sql(job, frag["sql"], j)
        path = os.path.join(wave_dir, "sql", f"{job}.sql")
        with open(path, "w") as f:
            f.write(sql)
        reads, _ = sqlutil.lineage(sqlutil.PARAM_RE.sub("x", sql))
        depends = {p for t in reads for p in producers.get(t, []) if p in all_task_jobs and p != job}
        t = build_task(job, frag, j, depends)
        tasks.append(t)
        log["jobs"].append({"job": job, "components": [c["type"] for c in j["components"]], "handled": handled,
                            "sql_file": os.path.relpath(path), "statements": len(sqlutil.split_statements(sql)),
                            "params": j["context_used"], "audit": frag["audit"],
                            "depends_on": sorted(depends)})
    return tasks


def self_checks(tasks, frozen_tasks, inv, wave_dir, job_params, log):
    def check(name, ok, detail="", job=None):
        log["checks"].append({"name": name, "ok": bool(ok), "job": job, "detail": detail})
    all_jobs = {t["task_key"] for t in tasks + frozen_tasks}
    for t in tasks:
        job = t["task_key"]
        sql = open(os.path.join(wave_dir, "sql", f"{job}.sql")).read()
        body = sqlutil.strip_comments(sql)
        check("sql_not_empty", sqlutil.split_statements(body), "empty SQL file", job)
        left = [s for s in ("${context.", "context.", "tRunJob", "globalMap") if s in body]
        check("no_talend_syntax", not left, f"Talend syntax left: {left}" if left else "", job)
        used = set(sqlutil.PARAM_RE.findall(body))
        passed = {p.split("=", 1)[0] for p in t["spark_python_task"]["parameters"]
                  if "=" in p and not p.startswith("--")}
        undeclared = sorted(used - passed) + sorted(u for u in used if u not in job_params)
        check("params_declared", not undeclared, f"used but not declared: {sorted(set(undeclared))}" if undeclared else "", job)
        expected = {d for d in inv["lineage"]["depends_on"].get(job, []) if d in all_jobs}
        got = {d["task_key"] for d in t.get("depends_on", [])}
        check("depends_on_matches_lineage", expected == got,
              f"expected {sorted(expected)}, got {sorted(got)}" if expected != got else "", job)
        if any(c["type"] == "tJava" for c in inv["jobs"][job]["components"]):
            check("tjava_audit_mapped", "--audit" in t["spark_python_task"]["parameters"], "", job)


def compare_frozen(n, frozen_dir, inv, plan):
    """Dry-run this converter on frozen waves; return differences (backport candidates), applying nothing."""
    diffs = []
    for k in range(1, n):
        wave = plan["waves"][k - 1]
        fz = os.path.join(frozen_dir, f"wave{k}")
        if not os.path.isdir(fz):
            continue
        with tempfile.TemporaryDirectory() as tmp:
            log = {"jobs": [], "checks": []}
            frozen_tasks, _ = load_frozen(frozen_dir, k)
            all_jobs = {t["task_key"] for t in frozen_tasks} | set(wave["jobs"])
            tasks = convert_jobs(wave["jobs"], inv, all_jobs, tmp, log)
            for job in wave["jobs"]:
                a = open(os.path.join(fz, "sql", f"{job}.sql")).read().splitlines()
                b = open(os.path.join(tmp, "sql", f"{job}.sql")).read().splitlines()
                if a != b:
                    diffs.append({"wave": k, "file": f"sql/{job}.sql",
                                  "diff": "\n".join(difflib.unified_diff(a, b, "frozen", "current", lineterm=""))})
            ft = json.dumps(json.load(open(os.path.join(fz, "tasks.json"))), indent=2, sort_keys=True).splitlines()
            ct = json.dumps(tasks, indent=2, sort_keys=True).splitlines()
            if ft != ct:
                diffs.append({"wave": k, "file": "tasks.json",
                              "diff": "\n".join(difflib.unified_diff(ft, ct, "frozen", "current", lineterm=""))})
    return diffs


def main(argv):
    ap = argparse.ArgumentParser()
    ap.add_argument("wave", type=int)
    ap.add_argument("--frozen", default="databricks/frozen")
    ap.add_argument("--wave-dir")
    ap.add_argument("--out")
    ap.add_argument("--inventory", default="out/discovery/inventory.json")
    ap.add_argument("--plan", default="out/waves/wave_plan.json")
    ap.add_argument("--compare-frozen", action="store_true")
    a = ap.parse_args(argv)
    inv = json.load(open(a.inventory))
    plan = json.load(open(a.plan))
    n = a.wave
    if a.compare_frozen:
        diffs = compare_frozen(n, a.frozen, inv, plan)
        for d in diffs:
            print(f"# wave {d['wave']} {d['file']}\n{d['diff']}\n")
        print(f"backport candidates: {len(diffs)} differing files (nothing applied)")
        return 0
    if not (a.wave_dir and a.out):
        ap.error("--wave-dir and --out are required")
    wave = plan["waves"][n - 1]
    log = {"wave": n, "converter": os.path.relpath(os.path.abspath(__file__)),
           "converter_sha256": sha256_file(os.path.abspath(__file__)), "jobs": [], "checks": []}
    try:
        frozen_tasks, sources = load_frozen(a.frozen, n)
    except ConversionError as e:
        log["checks"].append({"name": "frozen_waves_present", "ok": False, "detail": str(e)})
        frozen_tasks, sources = [], []
    log["frozen_sources"] = sources
    overlap = {t["task_key"] for t in frozen_tasks} & set(wave["jobs"])
    if overlap:
        log["checks"].append({"name": "no_regenerate_frozen", "ok": False, "detail": f"already frozen: {sorted(overlap)}"})
    all_jobs = {t["task_key"] for t in frozen_tasks} | set(wave["jobs"])
    tasks = convert_jobs(wave["jobs"], inv, all_jobs, a.wave_dir, log)
    merged_jobs = [t["task_key"] for t in frozen_tasks] + [t["task_key"] for t in tasks]
    job_params = {}
    for job in merged_jobs:
        for x in inv["jobs"][job]["context_used"]:
            job_params.setdefault(x, inv["jobs"][job]["context"].get(x)
                                  or inv["jobs"][inv["entry_job"]]["context"].get(x))
    self_checks(tasks, frozen_tasks, inv, a.wave_dir, job_params, log)
    job = {
        "name": f"talend_migration_wave{n}",
        "description": f"Talend {inv['entry_job']} migration, waves 1..{n} "
                       f"({'final' if wave['final'] else 'hybrid: triggered by Talend run-now'})",
        "tags": {"project": "talend_migration", "wave": str(n), "source": inv["entry_job"]},
        "max_concurrent_runs": 1,
        "timeout_seconds": 14400,
        "email_notifications": {"on_failure": [ON_FAILURE_EMAIL]},
        "job_clusters": [JOB_CLUSTER],
        "parameters": [{"name": k, "default": v} for k, v in sorted(job_params.items())],
        "tasks": frozen_tasks + tasks,
    }
    sched = inv.get("schedule")
    if wave["final"] and sched:
        job["schedule"] = {"quartz_cron_expression": sched["cron_quartz"], "timezone_id": sched["timezone"],
                           "pause_status": "UNPAUSED"}
    with open(os.path.join(a.wave_dir, "tasks.json"), "w") as f:
        json.dump(tasks, f, indent=2)
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    with open(a.out, "w") as f:
        json.dump(job, f, indent=2)
    log["ok"] = all(c["ok"] for c in log["checks"])
    log["tasks"] = len(job["tasks"])
    with open(os.path.join(a.wave_dir, "conversion_log.json"), "w") as f:
        json.dump(log, f, indent=2)
    bad = [c for c in log["checks"] if not c["ok"]]
    print(f"convert wave {n}: {len(tasks)} new + {len(frozen_tasks)} frozen tasks -> {a.out}; "
          f"checks {len(log['checks']) - len(bad)}/{len(log['checks'])} ok")
    for c in bad:
        print(f"  FAIL {c['name']} {c.get('job') or ''}: {c['detail']}")
    return 0 if not bad else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
