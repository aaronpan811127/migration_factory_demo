#!/usr/bin/env python3
"""Reconcile tables in a database against the Talend baseline, using the reconciliation spec.

Usage:
  reconcile.py --db <db> --spec out/recon/recon_spec.json --baseline out/baseline --tables T1 T2 ...
               [--rerun-db <db2>] [--previous <report.json>] [--frozen-tables T ...]
               [--mode wave|rebuild|e2e] [--overrides waves/waveN/recon_overrides.json] --out <report.json>

Runs L0..L5 per table in lineage order, stopping at a table's first failing level. Each failure has
{table, level, signature, expected, actual, key_diff_samples, likely_cause, fix_target, self_correctable}.
The report has failing_set (table:level) and progress_vs_previous. Exit 0 when every table passes.
"""
import argparse
import json
import math
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import sfsim  # noqa: E402

PLAYBOOK = {
    "missing_table": ("empty SQL or bad statement split", "converter SQL emission", True),
    "empty_after_success": ("empty SQL or bad statement split", "converter SQL emission", True),
    "L0_schema": ("CREATE OR REPLACE rewrite or type mapping", "converter DDL / sfsim", True),
    "L1_count_multiple": ("INSERT ran twice or wrong depends_on", "converter dependency mapping", True),
    "L1_count_context": ("parameter substitution/default changed the filter", "converter parameter mapping", True),
    "L1_count": ("filter or join changed", "that job's SQL rewrite (converter SQL emission)", True),
    "L2_context_columns": ("parameter substitution/default", "converter parameter mapping", True),
    "L2_profile": ("value transformation changed", "that job's SQL rewrite (converter SQL emission)", True),
    "L3_keys": ("filter or join changed", "that job's SQL rewrite (converter SQL emission)", True),
    "L3_values": ("expression, rounding or type change", "that job's SQL rewrite (converter SQL emission)", True),
    "L4_rerun": ("non-idempotent write", "converter write-mode handling", True),
    "L5_conservation": ("upstream table wrong or aggregate changed", "earliest failing upstream table", True),
    "frozen_table_changed": ("a frozen wave's table changed", "none: escalate to review", False),
    "rebuild_mismatch": ("rebuilt databases don't match the baseline (RAW/seed or replay differs)",
                         "none: escalate to review", False),
}


def close(a, b, rel=1e-9, abs_tol=0.0):
    if a == b:
        return True
    try:
        fa, fb = float(a), float(b)
    except (TypeError, ValueError):
        return False
    return math.isclose(fa, fb, rel_tol=rel, abs_tol=abs_tol)


def failure(table, level, signature, expected=None, actual=None, samples=None, mode="wave", frozen=False):
    if frozen:
        detail_sig = signature
        signature = "frozen_table_changed"
    elif mode == "rebuild":
        detail_sig = signature
        signature = "rebuild_mismatch"
    else:
        detail_sig = None
    cause, target, ok = PLAYBOOK[signature]
    f = {"table": table, "level": level, "signature": signature, "expected": expected, "actual": actual,
         "key_diff_samples": samples or {}, "likely_cause": cause, "fix_target": target, "self_correctable": ok}
    if detail_sig:
        f["underlying_signature"] = detail_sig
    return f


def key_diff(base_keys, cur_keys, n):
    missing = [k for k in base_keys if k not in cur_keys]
    extra = [k for k in cur_keys if k not in base_keys]
    changed = [k for k in base_keys if k in cur_keys and base_keys[k] != cur_keys[k]]
    return {"missing": missing[:n], "extra": extra[:n], "changed": changed[:n],
            "counts": {"missing": len(missing), "extra": len(extra), "changed": len(changed)}}


def check_table(entry, db, base_fp, base_prof, rerun_db, n_samples, mode, frozen, l2_only, tol):
    t = entry["table"]
    levels = {}
    mk = lambda *a, **k: failure(t, *a, mode=mode, frozen=frozen, **k)  # noqa: E731
    fp = sfsim.fingerprint(db, t)
    # L0
    if not fp["exists"]:
        levels["L0"] = "fail"
        return levels, mk("L0", "missing_table", expected="exists", actual="missing")
    if base_fp["row_count"] > 0 and fp["row_count"] == 0:
        levels["L0"] = "pass"
        levels["L1"] = "fail"
        return levels, mk("L1", "empty_after_success", expected=base_fp["row_count"], actual=0)
    if fp["columns"] != base_fp["columns"]:
        levels["L0"] = "fail"
        return levels, mk("L0", "L0_schema", expected=base_fp["columns"], actual=fp["columns"])
    levels["L0"] = "pass"
    # L1
    if fp["row_count"] != base_fp["row_count"]:
        levels["L1"] = "fail"
        e, a = base_fp["row_count"], fp["row_count"]
        if e and a > e and a % e == 0:
            sig = "L1_count_multiple"
        elif entry.get("context_params"):
            sig = "L1_count_context"
        else:
            sig = "L1_count"
        prof = sfsim.profile(db, t, entry)
        return levels, mk("L1", sig, expected=e, actual=a,
                          samples=key_diff(base_prof["key_hashes"], prof["key_hashes"], n_samples))
    levels["L1"] = "pass"
    # L2
    prof = sfsim.profile(db, t, entry)
    diff_cols = {}
    for col, bp in base_prof["columns"].items():
        cp = prof["columns"].get(col, {})
        bad = {k: {"expected": v, "actual": cp.get(k)} for k, v in bp.items()
               if not close(v, cp.get(k), tol["float_rel"])}
        if bad:
            diff_cols[col] = bad
    if diff_cols:
        levels["L2"] = "fail"
        ctx_cols = set(entry.get("context_columns", []))
        sig = "L2_context_columns" if ctx_cols and set(diff_cols) <= ctx_cols else "L2_profile"
        return levels, mk("L2", sig, expected={c: {k: v["expected"] for k, v in d.items()} for c, d in diff_cols.items()},
                          actual={c: {k: v["actual"] for k, v in d.items()} for c, d in diff_cols.items()})
    levels["L2"] = "pass"
    # L3
    if l2_only:
        levels["L3"] = "skipped_l2_only"
    elif fp["sha256"] != base_fp["sha256"]:
        levels["L3"] = "fail"
        kd = key_diff(base_prof["key_hashes"], prof["key_hashes"], n_samples)
        sig = "L3_keys" if kd["counts"]["missing"] or kd["counts"]["extra"] else "L3_values"
        return levels, mk("L3", sig, expected=base_fp["sha256"], actual=fp["sha256"], samples=kd)
    else:
        levels["L3"] = "pass"
    # L4
    if "L4" in entry["levels"]:
        if rerun_db is None:
            levels["L4"] = "skipped_no_rerun"
        else:
            fp2 = sfsim.fingerprint(rerun_db, t)
            if not fp2["exists"] or fp2.get("sha256") != fp["sha256"]:
                levels["L4"] = "fail"
                return levels, mk("L4", "L4_rerun", expected=fp["sha256"], actual=fp2.get("sha256"),
                                  samples={"rows_first_run": fp["row_count"], "rows_rerun": fp2.get("row_count")})
            levels["L4"] = "pass"
    # L5
    for rule in entry.get("conservation", []):
        need = [rule["left"]["table"], rule["right"]["table"]]
        if not all(sfsim.fingerprint(db, x)["exists"] for x in need):
            levels["L5"] = "skipped_upstream_absent"
            continue
        lv = sfsim.scalar(db, f"SELECT {rule['left']['expr']} FROM {rule['left']['table']}")
        rv = sfsim.scalar(db, f"SELECT {rule['right']['expr']} FROM {rule['right']['table']}")
        tl = rule.get("tolerance", {})
        allowed = tl.get("abs", 0) + tl.get("abs_per_left_row", 0) * fp["row_count"]
        ok = (lv <= rv) if rule["type"] == "count_le" else close(lv, rv, 0, allowed + 1e-9)
        if not ok:
            levels["L5"] = "fail"
            return levels, mk("L5", "L5_conservation", expected={"rule": rule["name"], "right": rv, "allowed": allowed},
                              actual={"left": lv})
        levels["L5"] = "pass"
    return levels, None


def reconcile(db, spec, baseline_dir, tables, rerun_db=None, previous=None, frozen_tables=(), mode="wave",
              overrides=None):
    fps = json.load(open(os.path.join(baseline_dir, "fingerprints.json")))
    profs = json.load(open(os.path.join(baseline_dir, "profiles.json")))
    entries = sorted([e for e in spec["tables"] if e["table"] in tables], key=lambda e: e["lineage_order"])
    unknown = sorted(set(tables) - {e["table"] for e in entries})
    results, failures = [], []
    for e in entries:
        tol = dict(e["tolerances"])
        if overrides and e["table"] in overrides.get("tables", {}):
            tol.update(overrides["tables"][e["table"]].get("tolerances", {}))
        l2_only = e["table"] in profs.get("l2_only", [])
        levels, f = check_table(e, db, fps["tables"][e["table"]], profs["tables"][e["table"]], rerun_db,
                                spec.get("max_samples", 20), mode, e["table"] in frozen_tables, l2_only, tol)
        results.append({"table": e["table"], "owning_wave": e["owning_wave"], "status": "fail" if f else "pass",
                        "levels": levels, "l2_only": l2_only})
        if f:
            failures.append(f)
    failing_set = [f"{f['table']}:{f['level']}" for f in failures]
    prog = None
    if previous and os.path.exists(previous):
        prev = json.load(open(previous))
        ps = set(prev.get("failing_set", []))
        cs = set(failing_set)
        prog = {"previous": previous, "previous_count": len(ps), "current_count": len(cs),
                "shrunk": cs < ps,
                "fixed": sorted(ps - cs), "new": sorted(cs - ps)}
    return {"db": db, "mode": mode, "tables": results, "unknown_tables": unknown, "failures": failures,
            "failing_set": failing_set, "failing_count": len(failures),
            "self_correctable_next": next((f for f in failures if f["self_correctable"]), None) is not None,
            "progress_vs_previous": prog, "ok": not failures and not unknown}


def main(argv):
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--spec", required=True)
    ap.add_argument("--baseline", required=True)
    ap.add_argument("--tables", nargs="+", required=True)
    ap.add_argument("--rerun-db")
    ap.add_argument("--previous")
    ap.add_argument("--frozen-tables", nargs="*", default=[])
    ap.add_argument("--mode", default="wave", choices=["wave", "rebuild", "e2e"])
    ap.add_argument("--overrides")
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    spec = json.load(open(a.spec))
    ov = json.load(open(a.overrides)) if a.overrides and os.path.exists(a.overrides) else None
    rep = reconcile(a.db, spec, a.baseline, a.tables, a.rerun_db, a.previous, a.frozen_tables, a.mode, ov)
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    with open(a.out, "w") as f:
        json.dump(rep, f, indent=2, default=str)
    for r in rep["tables"]:
        print(f"{r['status'].upper():4} {r['table']:22} " + " ".join(f"{k}={v}" for k, v in r["levels"].items()))
    for f_ in rep["failures"]:
        print(f"  -> {f_['table']} {f_['level']} {f_['signature']}: {f_['likely_cause']} [fix: {f_['fix_target']}]")
    print(f"reconcile ({a.mode}): {len(rep['tables']) - rep['failing_count']}/{len(rep['tables'])} pass -> {a.out}")
    return 0 if rep["ok"] else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
