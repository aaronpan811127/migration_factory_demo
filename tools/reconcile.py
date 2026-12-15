#!/usr/bin/env python3
"""Reconcile tables against the Talend baseline with the spec's levels (L0-L5) and playbook.

Usage: reconcile.py --db <db> --spec out/recon/recon_spec.json --baseline out/baseline --tables <t...>
                    [--rerun-db <db2>] [--previous <report.json>] [--wave N] --out <report.json>
Exit 0 = every table passes.
"""
import argparse
import json
import math
import os
import sqlite3
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import sfsim  # noqa: E402


def close(a, b, rel=1e-9):
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return math.isclose(a, b, rel_tol=rel, abs_tol=1e-9)
    return a == b


def playbook(spec, sig):
    return next(p for p in spec["playbook"] if p["signature"] == sig)


def diff_keys(base_rh, act_rh, limit=20):
    missing = sorted(set(base_rh) - set(act_rh))
    extra = sorted(set(act_rh) - set(base_rh))
    changed = sorted(k for k in set(base_rh) & set(act_rh) if base_rh[k] != act_rh[k])
    return {"missing": len(missing), "extra": len(extra), "changed": len(changed),
            "samples": {"missing": missing[:limit], "extra": extra[:limit], "changed": changed[:limit]}}


def scalar(db, sql):
    con = sqlite3.connect(db)
    try:
        return con.execute(sql).fetchone()[0]
    finally:
        con.close()


def check_table(t, entry, db, spec, fps, profs, rerun_db):
    """Returns (passed_levels, failure|None)."""
    base_fp, base_pr = fps.get(t), profs.get(t)
    passed = []

    def fail(level, sig, expected, actual, samples=None):
        pb = playbook(spec, sig)
        return passed, {"table": t, "level": level, "signature": sig, "expected": expected, "actual": actual,
                        "key_diff_samples": samples, "likely_cause": pb["likely_cause"], "fix_target": pb["fix_target"],
                        "self_correctable": pb["self_correctable"]}

    fp = sfsim.fingerprint(db, t)
    if not fp["exists"]:
        return fail("L0", "missing_table", "exists", "absent")
    if fp["columns"] != base_fp["columns"]:
        return fail("L0", "L0_schema", base_fp["columns"], fp["columns"])
    passed.append("L0")
    if fp["row_count"] != base_fp["row_count"]:
        b, a = base_fp["row_count"], fp["row_count"]
        if a == 0 and b > 0:
            return fail("L1", "zero_rows", b, a)
        if b and a % b == 0:
            return fail("L1", "L1_count_multiple", b, a)
        return fail("L1", "L1_count", b, a)
    passed.append("L1")
    pr = sfsim.profile(db, t, entry)
    bad = [c for c, s in base_pr["columns"].items()
           if any(not close(s.get(k), pr["columns"].get(c, {}).get(k)) for k in s)]
    if bad:
        ctx_cols = {v["column"] for v in entry.get("context_params", {}).values()}
        sig = "L2_context_param" if set(bad) <= ctx_cols else "L2_stats"
        return fail("L2", sig, {c: base_pr["columns"][c] for c in bad}, {c: pr["columns"].get(c) for c in bad})
    passed.append("L2")
    if base_pr.get("l2_only"):
        return passed + ["L3:skipped(l2_only)"], None
    if fp["sha256"] != base_fp["sha256"]:
        d = diff_keys(base_pr["row_hashes"], pr["row_hashes"])
        sig = "L3_keys" if d["missing"] or d["extra"] else "L3_changed"
        return fail("L3", sig, base_fp["sha256"], fp["sha256"], d)
    passed.append("L3")
    if rerun_db and "L4" in entry["levels"]:
        fp2 = sfsim.fingerprint(rerun_db, t)
        if fp2.get("sha256") != fp["sha256"]:
            return fail("L4", "L4_nondeterministic", fp["sha256"], fp2.get("sha256"))
        passed.append("L4")
    for rule in entry.get("conservation", []) if "L5" in entry["levels"] else []:
        a = scalar(db, f"SELECT {rule['expr']} FROM {t}")
        b = scalar(db, f"SELECT {rule['source_expr']} FROM {rule['source_table']}")
        if a is None or b is None or abs(a - b) > rule["tolerance_abs"] + 1e-9:
            return fail("L5", "L5_conservation", {rule["name"]: b}, {rule["name"]: a})
    if entry.get("conservation") and "L5" in entry["levels"]:
        passed.append("L5")
    return passed, None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--spec", required=True)
    ap.add_argument("--baseline", required=True)
    ap.add_argument("--tables", nargs="+", required=True)
    ap.add_argument("--rerun-db")
    ap.add_argument("--previous")
    ap.add_argument("--wave", type=int, help="current wave; failures on earlier waves' tables escalate")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    spec = json.load(open(a.spec))
    fps = json.load(open(os.path.join(a.baseline, "fingerprints.json")))
    profs = json.load(open(os.path.join(a.baseline, "profiles.json")))
    tables = sorted(a.tables, key=lambda t: spec["tables"][t]["order"])  # lineage order
    results, failures = [], []
    for t in tables:
        entry = spec["tables"][t]
        passed, f = check_table(t, entry, a.db, spec, fps["tables"], profs["tables"], a.rerun_db)
        if f and a.wave and entry["wave"] < a.wave:
            pb = playbook(spec, "frozen_table_changed")
            f.update(original_signature=f["signature"], signature="frozen_table_changed",
                     likely_cause=pb["likely_cause"], fix_target=pb["fix_target"], self_correctable=False)
        results.append({"table": t, "wave": entry["wave"], "passed_levels": passed, "status": "fail" if f else "pass"})
        if f:
            failures.append(f)
    failing = [f"{f['table']}:{f['level']}" for f in failures]
    progress = None
    if a.previous and os.path.exists(a.previous):
        prev = json.load(open(a.previous)).get("failing_set", [])
        progress = {"previous": len(prev), "current": len(failing),
                    "shrunk": set(failing) < set(prev) or (not failing and bool(prev)),
                    "new_failures": sorted(set(failing) - set(prev))}
    report = {"db": a.db, "rerun_db": a.rerun_db, "wave": a.wave, "tables": results, "failures": failures,
              "failing_set": failing, "progress_vs_previous": progress, "passed": not failures}
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    json.dump(report, open(a.out, "w"), indent=2)
    for r in results:
        print(f"{r['table']:22} {r['status']:4} {','.join(r['passed_levels'])}")
    for f in failures:
        print(f"FAIL {f['table']} {f['level']} {f['signature']} -> {f['fix_target']}")
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
