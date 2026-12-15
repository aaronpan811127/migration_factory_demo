#!/usr/bin/env python3
"""Local Databricks Jobs runner (simulation of jobs create/reset/delete and run-now).

Tasks run in depends_on order; each spark_python_task runs databricks/src/run_snowflake_sql.run()
against the SQLite Snowflake stand-in. Retries honour max_retries; fault_tasks inject one transient
failure on a task's first attempt. Polls are logged to a monitor log.
Registry: sim/dbx_registry.json (git-ignored), monotonic job IDs.
Real mode (Jobs API) is not available in this run's framework: both systems are simulated.
"""
import json
import os
import re
import sqlite3
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(ROOT, "databricks", "src"))
import sfsim  # noqa: E402
import run_snowflake_sql  # noqa: E402

REGISTRY = os.path.join(ROOT, "sim", "dbx_registry.json")
WS_RE = re.compile(r"^/Workspace/Shared/talend_migration/wave(\d+)/sql/(.+)$")
JP_RE = re.compile(r"\{\{\s*job\.parameters\.(\w+)\s*\}\}")


class TransientError(RuntimeError):
    pass


def _load():
    if os.path.exists(REGISTRY):
        return json.load(open(REGISTRY))
    return {"next_id": 1001, "next_run_id": 5001, "jobs": {}}


def _save(reg):
    os.makedirs(os.path.dirname(REGISTRY), exist_ok=True)
    json.dump(reg, open(REGISTRY, "w"), indent=2)


def create_or_reset(settings):
    reg = _load()
    name = settings["name"]
    if name in reg["jobs"]:
        reg["jobs"][name]["settings"] = settings
        action = "reset"
    else:
        reg["jobs"][name] = {"job_id": reg["next_id"], "settings": settings}
        reg["next_id"] += 1  # monotonic, never derived from len(registry)
        action = "create"
    _save(reg)
    return action, reg["jobs"][name]["job_id"]


def delete(name):
    reg = _load()
    gone = reg["jobs"].pop(name, None)
    _save(reg)
    return gone["job_id"] if gone else None


def resolve_sql_path(ws_path, working_wave=None):
    """Earlier waves run their frozen SQL; the wave under work (working_wave) runs waves/waveN/sql."""
    m = WS_RE.match(ws_path)
    if not m:
        raise FileNotFoundError(ws_path)
    w, f = m.groups()
    frozen = os.path.join(ROOT, "databricks", "frozen", f"wave{w}", "sql")
    working = os.path.join(ROOT, "waves", f"wave{w}", "sql")
    for base in ((working,) if working_wave is not None and int(w) == working_wave else (frozen, working)):
        p = os.path.join(base, f)
        if os.path.exists(p):
            return p
    raise FileNotFoundError(ws_path)


def _toposort(tasks):
    by = {t["task_key"]: t for t in tasks}
    done, order = set(), []

    def visit(k, stack=()):
        if k in done:
            return
        if k in stack:
            raise ValueError(f"cycle at {k}")
        for d in by[k].get("depends_on", []):
            if d["task_key"] not in by:
                raise ValueError(f"{k} depends on unknown task {d['task_key']}")
            visit(d["task_key"], stack + (k,))
        done.add(k)
        order.append(k)

    for t in tasks:
        visit(t["task_key"])
    return [by[k] for k in order]


def _run_task(task, db, job_params, log, working_wave=None):
    args = task["spark_python_task"]["parameters"]
    args = [JP_RE.sub(lambda m: job_params[m.group(1)], x) for x in args]
    sql_file, params, audit = None, {}, None
    i = 0
    while i < len(args):
        if args[i] == "--sql-file":
            sql_file = args[i + 1]
        elif args[i] == "--param":
            k, _, v = args[i + 1].partition("=")
            params[k] = v
        elif args[i] == "--audit":
            audit = args[i + 1]
        i += 2
    sql = open(resolve_sql_path(sql_file, working_wave)).read()
    con = sqlite3.connect(db)
    try:
        def execute(st):
            for t in sfsim.translate(st):
                con.execute(t)
        n = run_snowflake_sql.run(sql, params, execute, audit, log)
        con.commit()
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()
    return n


def run_now(settings, db, fault_tasks=(), job_parameters=None, monitor_log=None, log=print, retry_sleep=0.0, working_wave=None):
    reg = _load()
    job_id = reg["jobs"].get(settings["name"], {}).get("job_id")
    run_id = reg["next_run_id"]
    reg["next_run_id"] += 1
    _save(reg)
    params = {p["name"]: p["default"] for p in settings.get("parameters", [])}
    params.update(job_parameters or {})
    faults = set(fault_tasks)
    t_start = time.time()
    mon = open(monitor_log, "a") if monitor_log else None

    def poll(task_key, state, attempt=None, detail=None):
        line = f"{time.strftime('%H:%M:%S')} run={run_id} job={settings['name']} task={task_key} state={state}"
        if attempt is not None:
            line += f" attempt={attempt}"
        if detail is not None:
            line += f" detail={detail}"
        if mon is not None:
            mon.write(line + "\n")
            mon.flush()
        log(line)

    results, failed = [], set()
    for task in _toposort(settings["tasks"]):
        k = task["task_key"]
        if any(d["task_key"] in failed for d in task.get("depends_on", [])):
            failed.add(k)
            results.append({"task_key": k, "state": "UPSTREAM_FAILED", "attempts": 0})
            poll(k, "UPSTREAM_FAILED")
            continue
        attempts, state, err, n, t0 = 0, None, None, 0, time.time()
        while attempts <= task.get("max_retries", 0):
            attempts += 1
            poll(k, "RUNNING", attempts)
            try:
                if k in faults and attempts == 1:
                    raise TransientError("injected transient fault (simulated warehouse timeout)")
                n = _run_task(task, db, params, log, working_wave)
                state = "SUCCESS"
                break
            except Exception as e:  # noqa: BLE001
                err = f"{type(e).__name__}: {e}"
                poll(k, "FAILED", attempts, err)
                if attempts <= task.get("max_retries", 0):
                    poll(k, "RETRYING", attempts)
                    time.sleep(retry_sleep)
        if state != "SUCCESS":
            state = "FAILED"
            failed.add(k)
        poll(k, state, attempts)
        results.append({"task_key": k, "state": state, "attempts": attempts, "statements": n,
                        "seconds": round(time.time() - t0, 3), "error": err if state == "FAILED" else None,
                        "retried_after": err if state == "SUCCESS" and attempts > 1 else None})
    if mon is not None:
        mon.close()
    return {"run_id": run_id, "job_id": job_id, "job_name": settings["name"],
            "state": "FAILED" if failed else "SUCCESS", "duration_seconds": round(time.time() - t_start, 3),
            "parameters": params, "tasks": results}


if __name__ == "__main__":
    s = json.load(open(sys.argv[1]))
    print(json.dumps(run_now(s, sys.argv[2], sys.argv[3:]), indent=2))
