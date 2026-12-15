#!/usr/bin/env python3
"""Cut over wave N in the simulation: deploy, retire the previous hybrid job, rewrite the Talend master,
run (with monitoring, retries and optional injected faults), run the jobs still on Talend, reconcile
every target table end to end.

Usage:
  python3 tools/execute.py N --rebuild --prepare-only   # recreate sim DBs and reconcile them, then stop
  python3 tools/execute.py N [TASK_KEY ...]             # cutover; each TASK_KEY gets one transient fault

The cutover refuses to run unless out/review/waveN.md records "Decision: approved" or "Decision: skipped".
Outputs: out/runs/waveN_run.json, out/runs/waveN_monitor.log, out/runs/waveN_workspace.json,
out/recon/waveN_e2e.json, talend_project/hybrid/<master>_waveN.json.
"""
import argparse
import datetime as dt
import os
import re
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import dbx_sim  # noqa: E402
import factory as F  # noqa: E402
import reconcile as recon  # noqa: E402
import talend_sim  # noqa: E402

REGISTRY = F.P("sim", "workspace", "registry.json")


def review_decision(n):
    p = F.P("out", "review", f"wave{n}.md")
    if not os.path.exists(p):
        return None
    m = re.search(r"^\**Decision:?\**:?\s*\**\s*(approved|skipped|blocked)", open(p).read(), re.I | re.M)
    return m.group(1).lower() if m else None


def hybrid_master(n, job_id, job_name):
    inv, w = F.inv(), F.wave(n)
    master = inv["entry_job"]
    remaining = w["talend_remaining_after"]
    removed = F.jobs_through(n)
    if w["final"]:
        doc = {"master": master, "wave": n, "mode": "final",
               "trigger": {"enabled": False, "was": inv["schedule"],
                           "note": "Talend schedule disabled; Databricks job owns the schedule"},
               "steps": [], "databricks_job": {"job_id": job_id, "name": job_name}, "removed_tRunJobs": removed}
    else:
        doc = {"master": master, "wave": n, "mode": "hybrid",
               "trigger": {"enabled": True, **(inv["schedule"] or {})},
               "steps": [{"type": "databricks_run_now", "component": "tRESTClient (POST /api/2.1/jobs/run-now)",
                          "job_id": job_id, "job_name": job_name, "wait_for_completion": True,
                          "die_on_error": True}] +
                        [{"type": "tRunJob", "process": j, "transmit_whole_context": True} for j in remaining],
               "removed_tRunJobs": removed}
    path = F.P("talend_project", "hybrid", f"{master}_wave{n}.json")
    F.dump(doc, path)
    return doc, path


def main(argv):
    ap = argparse.ArgumentParser()
    ap.add_argument("wave", type=int)
    ap.add_argument("faults", nargs="*")
    ap.add_argument("--rebuild", action="store_true")
    ap.add_argument("--prepare-only", action="store_true")
    a = ap.parse_args(argv)
    n = a.wave
    if a.rebuild or not os.path.exists(F.PROD_DB) or not os.path.exists(F.SIM_DB):
        rb = F.rebuild(n)
        if not rb["ok"]:
            print(f"rebuild does not reconcile: {rb['failing_set']} (not self-correctable)")
            return 3
    if a.prepare_only:
        print(f"prepare-only: sim/snowflake.db and sim/prod_snowflake.db ready for wave {n}")
        return 0
    decision = review_decision(n)
    if decision not in ("approved", "skipped"):
        print(f"refusing cutover: out/review/wave{n}.md decision is {decision!r} (need approved or skipped)")
        return 4
    w = F.wave(n)
    job = F.load(F.P("databricks", "jobs", f"wave{n}.json"))
    started = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    t0 = time.time()
    ws = dbx_sim.Workspace(REGISTRY)
    events = []
    prev_name = f"talend_migration_wave{n - 1}"
    if n > 1 and ws.find(prev_name) is None:
        # fresh sandbox: restore the live workspace state (previous wave's job) from the repo
        ws.create(F.load(F.P("databricks", "jobs", f"wave{n - 1}.json")), note="restored from repo")
        events.append(f"restored {prev_name} from databricks/jobs/wave{n - 1}.json")
    job_id, how = ws.deploy(job)
    events.append(f"{how} {job['name']} job_id={job_id}")
    if n > 1:
        pid = ws.find(prev_name)
        if pid is not None:
            ws.delete(pid)
            events.append(f"retired {prev_name} job_id={pid}")
    master, master_path = hybrid_master(n, job_id, job["name"])
    events.append(f"Talend master rewritten ({master['mode']}): {os.path.relpath(master_path, F.ROOT)}")
    monitor_log = F.P("out", "runs", f"wave{n}_monitor.log")
    os.makedirs(os.path.dirname(monitor_log), exist_ok=True)
    if os.path.exists(monitor_log):
        os.remove(monitor_log)
    with open(monitor_log, "a") as f:
        f.write(f"# wave {n} cutover run, {started}; injected faults: {a.faults or 'none'}\n")
    steps = []
    talend_log = []
    trigger = "PERIODIC" if w["final"] else "ONE_TIME (Talend run-now)"
    run = dbx_sim.run_now(ws, job_id, F.PROD_DB, F.sql_dirs(n), faults=a.faults, monitor_log=monitor_log,
                          trigger=trigger)
    steps.append({"type": "databricks_run_now", "run_id": run["run_id"], "job_id": job_id,
                  "result_state": run["state"]["result_state"], "duration_ms": run["run_duration_ms"]})
    if run["state"]["result_state"] == "SUCCESS":
        for s in master["steps"]:
            if s["type"] == "tRunJob":
                r = talend_sim.run_job(F.PROD_DB, s["process"], F.inv(), F.entry_context(), log=talend_log.append)
                steps.append({"type": "tRunJob", "process": s["process"], "status": r["status"],
                              "duration_s": r["duration_s"]})
    with open(monitor_log, "a") as f:
        for line in talend_log:
            if line is not None:
                f.write(f"talend {line}\n")
    e2e = recon.reconcile(F.PROD_DB, F.spec(), F.BASELINE, F.inv()["target_tables"], mode="e2e",
                          frozen_tables=F.tables_through(n - 1))
    F.dump(e2e, F.P("out", "recon", f"wave{n}_e2e.json"))
    ok = run["state"]["result_state"] == "SUCCESS" and e2e["ok"]
    record = {"wave": n, "started_at": started, "duration_s": round(time.time() - t0, 3), "review": decision,
              "result": "SUCCESS" if ok else "FAILED", "events": events, "steps": steps,
              "injected_faults": a.faults,
              "retries": {t["task_key"]: t["retries"] for t in run["tasks"] if t["retries"]},
              "databricks_run": run, "talend_log": talend_log, "e2e_reconcile": f"out/recon/wave{n}_e2e.json",
              "e2e_ok": e2e["ok"], "e2e_failing_set": e2e["failing_set"],
              "still_on_talend": w["talend_remaining_after"]}
    F.dump(record, F.P("out", "runs", f"wave{n}_run.json"))
    F.dump(ws.state, F.P("out", "runs", f"wave{n}_workspace.json"))
    for e in events:
        print(e)
    print(f"run {run['run_id']}: {run['state']['result_state']}; retries {record['retries'] or 'none'}; "
          f"Talend steps {len([s for s in steps if s['type'] == 'tRunJob'])}; "
          f"e2e {'ok' if e2e['ok'] else 'FAILED ' + str(e2e['failing_set'])}; {record['duration_s']}s")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
