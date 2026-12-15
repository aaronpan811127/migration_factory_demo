"""Shared helpers for baseline, validate, execute and freeze: paths, rebuild, job runs."""
import glob
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile

TOOLS = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(TOOLS, ".."))
sys.path.insert(0, TOOLS)
import dbx_sim  # noqa: E402
import reconcile as recon  # noqa: E402
import sfsim  # noqa: E402
import talend_sim  # noqa: E402

P = lambda *a: os.path.join(ROOT, *a)  # noqa: E731
SIM_DB = P("sim", "snowflake.db")
PROD_DB = P("sim", "prod_snowflake.db")
INVENTORY = P("out", "discovery", "inventory.json")
PLAN = P("out", "waves", "wave_plan.json")
SPEC = P("out", "recon", "recon_spec.json")
BASELINE = P("out", "baseline")
FROZEN = P("databricks", "frozen")


def load(path):
    with open(path) as f:
        return json.load(f)


def dump(obj, path):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with open(path, "w") as f:
        json.dump(obj, f, indent=2, default=str)


def inv():
    return load(INVENTORY)


def plan():
    return load(PLAN)


def spec():
    return load(SPEC)


def wave(n):
    return plan()["waves"][n - 1]


def tables_through(n):
    return [t for w in plan()["waves"][:n] for t in w["tables"]]


def jobs_through(n):
    return [j for w in plan()["waves"][:n] for j in w["jobs"]]


def sha256(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def sql_dirs(n, include_current=True):
    dirs = [P("databricks", "frozen", f"wave{k}", "sql") for k in range(1, n)]
    if include_current:
        dirs.append(P("waves", f"wave{n}", "sql"))
    return dirs


def raw_fingerprints(db):
    return {t: sfsim.fingerprint(db, t) for t in inv()["source_tables"]}


def regenerate_source_db():
    """Recreate sim/snowflake.db from sim/seed/*.csv (real exports) or the deterministic generator."""
    seeds = sorted(glob.glob(P("sim", "seed", "*.csv")))
    if os.path.exists(SIM_DB):
        os.remove(SIM_DB)
    if seeds:
        import csv
        con = sfsim.connect(SIM_DB)
        for s in seeds:
            t = os.path.splitext(os.path.basename(s))[0].upper()
            with open(s) as f:
                rows = list(csv.reader(f))
            cols = rows[0]
            con.execute(f"CREATE TABLE {t} ({', '.join(cols)})")
            con.executemany(f"INSERT INTO {t} VALUES ({', '.join('?' * len(cols))})", rows[1:])
        con.commit()
        con.close()
        return "seed_csv"
    subprocess.run([sys.executable, P("tools", "gen_estate.py"), P("talend_project"), SIM_DB, "--db-only"],
                   check=True, stdout=subprocess.DEVNULL)
    return "gen_estate"


def frozen_tasks(n):
    tasks = []
    for k in range(1, n):
        tasks += load(P("databricks", "frozen", f"wave{k}", "tasks.json"))
    return tasks


def run_job_settings(settings, db, dirs, faults=(), monitor_log=None, workspace=None, trigger="ONE_TIME"):
    """Deploy settings into a (temporary unless given) workspace and run it."""
    tmp = None
    if workspace is None:
        tmp = tempfile.mkdtemp()
        workspace = os.path.join(tmp, "registry.json")
    ws = dbx_sim.Workspace(workspace)
    jid, _ = ws.deploy(settings)
    run = dbx_sim.run_now(ws, jid, db, dirs, faults=faults, monitor_log=monitor_log, trigger=trigger)
    if tmp:
        shutil.rmtree(tmp, ignore_errors=True)
    return run


def replay_prod(n, log=print):
    """sim/prod_snowflake.db = source + frozen waves 1..n-1 on Databricks + remaining jobs on Talend."""
    shutil.copy(SIM_DB, PROD_DB)
    steps = []
    ft = frozen_tasks(n)
    if ft:
        settings = {"name": f"replay_frozen_waves_1_{n - 1}", "tasks": ft,
                    "parameters": [{"name": k, "default": v} for k, v in job_param_defaults().items()]}
        run = run_job_settings(settings, PROD_DB, sql_dirs(n, include_current=False))
        steps.append({"type": "databricks_replay", "waves": list(range(1, n)),
                      "result_state": run["state"]["result_state"], "tasks": len(ft)})
        if run["state"]["result_state"] != "SUCCESS":
            raise RuntimeError(f"replay of frozen waves failed: {run['tasks']}")
    remaining = [j for j in inv()["migrated_jobs"] if j not in jobs_through(n - 1)]
    talend_sim.run_jobs(PROD_DB, remaining, inv(), context=entry_context(), log=lambda m: None)
    steps.append({"type": "talend", "jobs": remaining})
    log(f"prod replay: frozen waves 1..{n - 1} + Talend {len(remaining)} jobs")
    return steps


def entry_context():
    i = inv()
    return dict(i["jobs"][i["entry_job"]]["context"])


def job_param_defaults():
    i = inv()
    out = {}
    for j in i["migrated_jobs"]:
        for x in i["jobs"][j]["context_used"]:
            out.setdefault(x, i["jobs"][j]["context"].get(x) or entry_context().get(x))
    return out


def rebuild(n, log=print):
    """Recreate source + prod stand-ins and reconcile them against the baseline. Returns the report."""
    how = regenerate_source_db()
    base = load(os.path.join(BASELINE, "fingerprints.json"))
    raw = raw_fingerprints(SIM_DB)
    raw_bad = [t for t, fp in raw.items() if fp.get("sha256") != base["source_tables"][t].get("sha256")]
    steps = replay_prod(n, log)
    rep = recon.reconcile(PROD_DB, spec(), BASELINE, inv()["target_tables"], mode="rebuild",
                          frozen_tables=tables_through(n - 1))
    if raw_bad:
        rep["ok"] = False
        rep["failures"].insert(0, {"table": ",".join(raw_bad), "level": "RAW", "signature": "rebuild_mismatch",
                                   "likely_cause": "RAW data differs from the baseline's", "fix_target": "none",
                                   "self_correctable": False})
        rep["failing_set"].insert(0, "RAW:L3")
        rep["failing_count"] += 1
    rep["rebuild"] = {"source": how, "raw_ok": not raw_bad, "steps": steps}
    dump(rep, P("out", "recon", f"wave{n}_rebuild.json"))
    log(f"rebuild wave {n}: source via {how}, RAW {'ok' if not raw_bad else 'DIFFERS ' + str(raw_bad)}, "
        f"prod reconcile {'ok' if rep['ok'] else 'FAILED ' + str(rep['failing_set'])}")
    return rep
