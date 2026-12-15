"""Shared helpers for validate.py, execute.py and baseline.py."""
import json
import os
import shutil
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import sfsim  # noqa: E402

SIM_DB = os.path.join(ROOT, "sim", "snowflake.db")
PROD_DB = os.path.join(ROOT, "sim", "prod_snowflake.db")


def p(*parts):
    return os.path.join(ROOT, *parts)


def load(*parts):
    return json.load(open(p(*parts)))


def dump(obj, *parts):
    path = p(*parts)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    json.dump(obj, open(path, "w"), indent=2)


def check_mode(mode):
    if mode != "sim":
        sys.exit("real mode is not available in this run (connections: snowflake=sim databricks=sim)")


def rebuild_sources():
    """Recreate sim/snowflake.db from sim/seed/*.csv if present, else gen_estate.py --db-only."""
    seed = p("sim", "seed")
    csvs = [f for f in os.listdir(seed) if f.endswith(".csv")] if os.path.isdir(seed) else []
    if csvs:
        raise NotImplementedError("CSV seeding is only needed for real Talend exports")
    subprocess.check_call([sys.executable, p("tools", "gen_estate.py"), "--db-only", p("talend_project"), SIM_DB],
                          stdout=subprocess.DEVNULL)


def source_drift():
    """Source (RAW) tables that differ from the baseline's recorded fingerprints."""
    base = load("out", "baseline", "fingerprints.json")["sources"]
    return [t for t, fp in base.items() if sfsim.fingerprint(SIM_DB, t) != fp]


def fresh_copy(dst):
    if os.path.exists(dst):
        os.remove(dst)
    shutil.copy(SIM_DB, dst)
    return dst


def wave_tables(plan, upto):
    return [t for w in plan["waves"][:upto] for t in w["target_tables"]]


def all_tables(plan):
    return wave_tables(plan, len(plan["waves"]))


def talend_remaining(plan, inv, migrated_waves):
    done = {j for w in plan["waves"][:migrated_waves] for j in w["jobs"]}
    return [j for j in inv["orchestrations"][inv["entry_job"]] if j not in done]


def run_reconcile(db, tables, out, rerun_db=None, previous=None, wave=None):
    cmd = [sys.executable, p("tools", "reconcile.py"), "--db", db, "--spec", p("out", "recon", "recon_spec.json"),
           "--baseline", p("out", "baseline"), "--tables", *tables, "--out", out]
    if rerun_db:
        cmd += ["--rerun-db", rerun_db]
    if previous:
        cmd += ["--previous", previous]
    if wave:
        cmd += ["--wave", str(wave)]
    rc = subprocess.call(cmd)
    return rc, json.load(open(out))
