#!/usr/bin/env python3
"""Local stand-in for the Databricks Jobs API: a workspace registry (create/reset/delete, monotonic job
IDs) and run-now, which runs the task graph in parallel with retries and logs monitoring polls.

Tasks run databricks/src/run_snowflake_sql.py in simulation mode against a SQLite stand-in.

CLI:
  dbx_sim.py deploy --workspace sim/workspace/registry.json --job databricks/jobs/wave1.json
  dbx_sim.py run --workspace ... --job-name talend_migration_wave1 --db sim/prod_snowflake.db
                 --sql-dir waves/wave1/sql [--sql-dir ...] [--fault TASK_KEY ...] [--monitor-log PATH]
"""
import argparse
import datetime as dt
import importlib.util
import json
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
RUNNER_PATH = os.path.join(ROOT, "databricks", "src", "run_snowflake_sql.py")
JOB_PARAM_RE = re.compile(r"\{\{\s*job\.parameters\.([A-Za-z_]\w*)\s*\}\}")
RETRY_SCALE = 1 / 60000.0 * 0.05  # 60 s min_retry_interval -> 0.05 s simulated
POLL_S = 0.05


def now_iso():
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")[:-4] + "Z"


def load_runner():
    spec = importlib.util.spec_from_file_location("run_snowflake_sql", RUNNER_PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class TransientSnowflakeError(Exception):
    pass


class Workspace:
    def __init__(self, path):
        self.path = path
        if os.path.exists(path):
            with open(path) as f:
                self.state = json.load(f)
        else:
            self.state = {"next_job_id": 1001, "next_run_id": 50001, "jobs": {}, "events": []}

    def save(self):
        os.makedirs(os.path.dirname(os.path.abspath(self.path)), exist_ok=True)
        with open(self.path, "w") as f:
            json.dump(self.state, f, indent=2)

    def _event(self, kind, **kw):
        self.state["events"].append({"at": now_iso(), "event": kind, **kw})

    def find(self, name):
        for jid, j in self.state["jobs"].items():
            if j["settings"]["name"] == name:
                return int(jid)
        return None

    def create(self, settings, note=None):
        jid = self.state["next_job_id"]  # monotonic, never reused (not 1000+len(registry))
        self.state["next_job_id"] += 1
        self.state["jobs"][str(jid)] = {"job_id": jid, "settings": settings, "created_time": now_iso()}
        self._event("jobs/create", job_id=jid, name=settings["name"], note=note)
        self.save()
        return jid

    def reset(self, jid, settings):
        self.state["jobs"][str(jid)]["settings"] = settings
        self.state["jobs"][str(jid)]["reset_time"] = now_iso()
        self._event("jobs/reset", job_id=jid, name=settings["name"])
        self.save()
        return jid

    def deploy(self, settings):
        jid = self.find(settings["name"])
        if jid is None:
            return self.create(settings), "created"
        return self.reset(jid, settings), "reset"

    def delete(self, jid):
        j = self.state["jobs"].pop(str(jid))
        self._event("jobs/delete", job_id=jid, name=j["settings"]["name"])
        self.save()

    def get(self, jid):
        return self.state["jobs"][str(jid)]

    def new_run_id(self):
        rid = self.state["next_run_id"]
        self.state["next_run_id"] += 1
        self.save()
        return rid


def resolve_params(params, job_params):
    out = []
    for p in params:
        out.append(JOB_PARAM_RE.sub(lambda m: str(job_params[m.group(1)]) if m.group(1) in job_params else m.group(0), p))
    return out


def run_now(ws, job_id, db, sql_dirs, job_parameters=None, faults=(), monitor_log=None, trigger="ONE_TIME",
            max_workers=4):
    """Run a deployed job. Returns the run record (Jobs API runs/get shape, simplified)."""
    runner = load_runner()
    settings = ws.get(job_id)["settings"]
    jp = {p["name"]: p["default"] for p in settings.get("parameters", [])}
    jp.update(job_parameters or {})
    run_id = ws.new_run_id()
    tasks = {t["task_key"]: t for t in settings["tasks"]}
    deps = {k: [d["task_key"] for d in t.get("depends_on", [])] for k, t in tasks.items()}
    state = {k: {"life_cycle_state": "PENDING", "result_state": None, "attempts": []} for k in tasks}
    pending_faults = set(faults)
    lock = threading.Lock()
    done_evt = threading.Event()
    monitor_lines = []

    def sql_resolver(path):
        base = os.path.basename(path)
        for d in sql_dirs:
            p = os.path.join(d, base)
            if os.path.exists(p):
                return p
        raise FileNotFoundError(f"{path} not uploaded (searched {sql_dirs})")

    def run_task(key):
        t = tasks[key]
        max_retries = t.get("max_retries", 0)
        attempt = 0
        while True:
            with lock:
                state[key]["life_cycle_state"] = "RUNNING"
            t0 = time.time()
            rec = {"attempt": attempt, "start_time": now_iso()}
            try:
                with lock:
                    inject = key in pending_faults
                    pending_faults.discard(key)
                if inject:
                    time.sleep(0.02)
                    raise TransientSnowflakeError(
                        "250001 (08001): Failed to connect to DB: acme-eu1.snowflakecomputing.com:443 "
                        "(injected transient fault)")
                args = resolve_params(t["spark_python_task"]["parameters"], jp) + ["--sim-db", db]
                r = runner.run(args, sql_path_resolver=sql_resolver)
                rec.update(result_state="SUCCESS", statements=len(r["statements"]), log=r["log"])
            except Exception as e:  # noqa: BLE001
                rec.update(result_state="FAILED", error=f"{type(e).__name__}: {e}")
            rec["duration_ms"] = int((time.time() - t0) * 1000)
            with lock:
                state[key]["attempts"].append(rec)
            if rec["result_state"] == "SUCCESS":
                with lock:
                    state[key].update(life_cycle_state="TERMINATED", result_state="SUCCESS")
                return
            if attempt >= max_retries:
                with lock:
                    state[key].update(life_cycle_state="TERMINATED", result_state="FAILED")
                return
            attempt += 1
            with lock:
                state[key]["life_cycle_state"] = "WAITING_FOR_RETRY"
            time.sleep(t.get("min_retry_interval_millis", 0) * RETRY_SCALE)

    def snapshot():
        with lock:
            return {k: (v["result_state"] if v["result_state"] is not None else v["life_cycle_state"])
                    for k, v in state.items()}

    def monitor():
        last = None
        while True:
            snap = snapshot()
            line = f"{now_iso()} run_id={run_id} " + " ".join(f"{k}={s}" for k, s in snap.items())
            if snap != last:
                monitor_lines.append(line)
                last = snap
            if done_evt.is_set():
                monitor_lines.append(f"{now_iso()} run_id={run_id} poll=final " +
                                     " ".join(f"{k}={s}" for k, s in snapshot().items()))
                return
            time.sleep(POLL_S)

    start = time.time()
    start_iso = now_iso()
    mon = threading.Thread(target=monitor, daemon=True)
    mon.start()
    futures = {}
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        while True:
            with lock:
                for k in tasks:
                    s = state[k]
                    if s["life_cycle_state"] != "PENDING" or k in futures:
                        continue
                    dstates = [state[d]["result_state"] for d in deps[k]]
                    if any(x in ("FAILED", "UPSTREAM_FAILED") for x in dstates):
                        s.update(life_cycle_state="TERMINATED", result_state="UPSTREAM_FAILED")
                    elif all(x == "SUCCESS" for x in dstates):
                        futures[k] = pool.submit(run_task, k)
                finished = all(v["life_cycle_state"] == "TERMINATED" for v in state.values())
            if finished:
                break
            time.sleep(0.01)
    done_evt.set()
    mon.join()
    results = [v["result_state"] for v in state.values()]
    result_state = "SUCCESS" if all(r == "SUCCESS" for r in results) else "FAILED"
    run = {
        "run_id": run_id, "job_id": job_id, "run_name": settings["name"], "trigger": trigger,
        "job_parameters": jp, "start_time": start_iso, "end_time": now_iso(),
        "run_duration_ms": int((time.time() - start) * 1000),
        "state": {"life_cycle_state": "TERMINATED", "result_state": result_state},
        "tasks": [{"task_key": k, "depends_on": deps[k], "result_state": state[k]["result_state"],
                   "attempts": state[k]["attempts"], "retries": max(len(state[k]["attempts"]) - 1, 0)}
                  for k in tasks],
    }
    if monitor_log is not None:
        os.makedirs(os.path.dirname(os.path.abspath(monitor_log)), exist_ok=True)
        with open(monitor_log, "a") as f:
            for line in monitor_lines:
                if line is not None:
                    f.write(line + "\n")
    ws._event("jobs/run-now", job_id=job_id, run_id=run_id, result_state=result_state)
    ws.save()
    return run


def main(argv):
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("deploy")
    d.add_argument("--workspace", required=True)
    d.add_argument("--job", required=True)
    r = sub.add_parser("run")
    r.add_argument("--workspace", required=True)
    r.add_argument("--job-name", required=True)
    r.add_argument("--db", required=True)
    r.add_argument("--sql-dir", action="append", default=[])
    r.add_argument("--fault", action="append", default=[])
    r.add_argument("--monitor-log")
    a = ap.parse_args(argv)
    ws = Workspace(a.workspace)
    if a.cmd == "deploy":
        jid, how = ws.deploy(json.load(open(a.job)))
        print(f"{how} job_id={jid}")
        return 0
    jid = ws.find(a.job_name)
    if jid is None:
        print(f"job {a.job_name} not found")
        return 1
    run = run_now(ws, jid, a.db, a.sql_dir, faults=a.fault, monitor_log=a.monitor_log)
    print(json.dumps({"run_id": run["run_id"], "state": run["state"],
                      "tasks": {t["task_key"]: t["result_state"] for t in run["tasks"]}}, indent=1))
    return 0 if run["state"]["result_state"] == "SUCCESS" else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
