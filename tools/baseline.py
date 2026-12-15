#!/usr/bin/env python3
"""Capture the Talend baseline: run the entry job's sequence on a copy of the stand-in, fingerprint and
profile every target table, and check Talend repeats itself on a fresh copy.

Usage: python3 tools/baseline.py
Writes out/baseline/fingerprints.json and out/baseline/profiles.json (the db copies are git-ignored).
"""
import datetime as dt
import os
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import factory as F  # noqa: E402
import sfsim  # noqa: E402
import talend_sim  # noqa: E402


def main():
    inv, spec = F.inv(), F.spec()
    if not os.path.exists(F.SIM_DB):
        F.regenerate_source_db()
    entries = {e["table"]: e for e in spec["tables"]}
    seq = inv["orchestrations"][inv["entry_job"]]
    os.makedirs(F.BASELINE, exist_ok=True)
    dbs = [os.path.join(F.BASELINE, "snowflake_talend.db"), os.path.join(F.BASELINE, "snowflake_talend_rerun.db")]
    audit = []
    for db in dbs:
        shutil.copy(F.SIM_DB, db)
        talend_sim.run_jobs(db, seq, inv, context=F.entry_context(), log=audit.append)
    fps = {t: sfsim.fingerprint(dbs[0], t) for t in inv["target_tables"]}
    fps2 = {t: sfsim.fingerprint(dbs[1], t) for t in inv["target_tables"]}
    l2_only = [t for t in fps if fps[t].get("sha256") != fps2[t].get("sha256")]
    empty = [t for t, fp in fps.items() if not fp.get("row_count")]
    now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    F.dump({"generated_at": now, "entry_job": inv["entry_job"], "sequence": seq, "context": F.entry_context(),
            "source_tables": F.raw_fingerprints(F.SIM_DB), "tables": fps, "talend_log": audit[:50]},
           os.path.join(F.BASELINE, "fingerprints.json"))
    F.dump({"generated_at": now, "l2_only": l2_only,
            "tables": {t: sfsim.profile(dbs[0], t, entries[t]) for t in inv["target_tables"]}},
           os.path.join(F.BASELINE, "profiles.json"))
    for t, fp in fps.items():
        print(f"{t:22} rows={fp['row_count']:6} sha={fp['sha256'][:12]}{'  L2-only' if t in l2_only else ''}")
    print(f"baseline: {len(fps)} tables, repeatable: {not l2_only}, empty: {empty or 'none'}")
    return 1 if empty else 0


if __name__ == "__main__":
    sys.exit(main())
