#!/usr/bin/env python3
"""Capture the Talend baseline: run the entry job's SQL in Talend order on a copy of the sources.

Usage: python3 tools/baseline.py [--mode sim]
Writes out/baseline/fingerprints.json and out/baseline/profiles.json (the .db copies are git-ignored).
"""
import argparse
import os

from common import SIM_DB, check_mode, dump, fresh_copy, load, p
import sfsim
import talend_sim


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="sim")
    a = ap.parse_args()
    check_mode(a.mode)
    if not os.path.exists(SIM_DB):
        from common import rebuild_sources
        rebuild_sources()
    inv, spec = load("out", "discovery", "inventory.json"), load("out", "recon", "recon_spec.json")
    seq = inv["orchestrations"][inv["entry_job"]]
    dbs = [fresh_copy(p("out", "baseline", "snowflake_talend.db")), fresh_copy(p("out", "baseline", "snowflake_talend_rerun.db"))]
    for db in dbs:
        talend_sim.run_jobs(db, seq, inv, log=lambda m: None)
    fps, profs, l2_only = {}, {}, []
    for t in inv["target_tables"]:
        fp, fp2 = sfsim.fingerprint(dbs[0], t), sfsim.fingerprint(dbs[1], t)
        pr = sfsim.profile(dbs[0], t, spec["tables"][t])
        if fp != fp2:
            pr["l2_only"] = True
            l2_only.append(t)
        fps[t], profs[t] = fp, pr
    sources = {t: sfsim.fingerprint(SIM_DB, t) for t in inv["lineage"]["source_tables"]}
    dump({"entry_job": inv["entry_job"], "sequence": seq, "tables": fps, "sources": sources, "l2_only": l2_only},
         "out", "baseline", "fingerprints.json")
    dump({"tables": profs}, "out", "baseline", "profiles.json")
    for t in inv["target_tables"]:
        print(f"{t:22} rows={fps[t]['row_count']:5} {'L2-only' if t in l2_only else 'repeatable'}")


if __name__ == "__main__":
    main()
