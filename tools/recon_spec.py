#!/usr/bin/env python3
"""Generate the reconciliation spec from the inventory and wave plan.

Usage: python3 tools/recon_spec.py out/discovery/inventory.json out/waves/wave_plan.json out/recon/recon_spec.json
"""
import json
import re
import sys

# Declared unique columns (from the source system's data contract) for tables without GROUP BY/MERGE keys.
DECLARED_UNIQUE = {
    "STG_CUSTOMERS": ["customer_id"], "STG_PRODUCTS": ["product_id"], "STG_ORDERS": ["order_id"],
    "STG_ORDER_ITEMS": ["order_item_id"], "MART_CUSTOMER_LTV": ["customer_id"],
}
CONSERVATION = {
    "MART_DAILY_SALES": [{"name": "units_conserved", "expr": "SUM(units)", "source_table": "INT_ORDER_LINES",
                          "source_expr": "SUM(quantity)", "tolerance_abs": 0}],
    "MART_CUSTOMER_LTV": [{"name": "customers_conserved", "expr": "COUNT(*)", "source_table": "INT_CUSTOMER_ORDERS",
                           "source_expr": "COUNT(*)", "tolerance_abs": 0},
                          {"name": "ltv_conserved", "expr": "SUM(ltv)", "source_table": "INT_CUSTOMER_ORDERS",
                           "source_expr": "SUM(total_amount)", "tolerance_abs": 0.01}],
    "RPT_EXEC_SUMMARY": [{"name": "customers_conserved", "expr": "SUM(customers)", "source_table": "MART_CUSTOMER_LTV",
                          "source_expr": "COUNT(*)", "tolerance_abs": 0}],
}
PLAYBOOK = [
    {"signature": "missing_table", "match": "L0 table absent after a SUCCESS run", "likely_cause": "empty SQL or bad statement split", "fix_target": "sql_emission", "self_correctable": True},
    {"signature": "zero_rows", "match": "table exists with 0 rows, baseline > 0", "likely_cause": "empty SQL or bad statement split", "fix_target": "sql_emission", "self_correctable": True},
    {"signature": "L0_schema", "match": "column names or normalized types differ", "likely_cause": "CREATE OR REPLACE rewrite or type mapping", "fix_target": "ddl_or_sfsim", "self_correctable": True},
    {"signature": "L1_count_multiple", "match": "row count is an exact multiple of the baseline", "likely_cause": "double INSERT or wrong depends_on", "fix_target": "dependency_mapping", "self_correctable": True},
    {"signature": "L1_count", "match": "row count differs", "likely_cause": "filter or join rewrite", "fix_target": "job_sql_rewrite", "self_correctable": True},
    {"signature": "L2_context_param", "match": "L2 differs only on ${context.x}-filtered columns", "likely_cause": "context parameter mapping", "fix_target": "parameter_mapping", "self_correctable": True},
    {"signature": "L2_stats", "match": "column stats differ", "likely_cause": "expression rewrite", "fix_target": "job_sql_rewrite", "self_correctable": True},
    {"signature": "L3_keys", "match": "keys missing or extra", "likely_cause": "that job's SQL rewrite", "fix_target": "job_sql_rewrite", "self_correctable": True},
    {"signature": "L3_changed", "match": "same keys, changed rows", "likely_cause": "that job's SQL rewrite", "fix_target": "job_sql_rewrite", "self_correctable": True},
    {"signature": "L4_nondeterministic", "match": "second run differs", "likely_cause": "write mode (append instead of replace)", "fix_target": "write_mode", "self_correctable": True},
    {"signature": "L5_conservation", "match": "conservation rule broken", "likely_cause": "aggregation rewrite", "fix_target": "job_sql_rewrite", "self_correctable": True},
    {"signature": "frozen_table_changed", "match": "a frozen earlier wave's table differs", "likely_cause": "frozen tasks or upstream data changed", "fix_target": "escalate", "self_correctable": False},
    {"signature": "source_mismatch", "match": "rebuilt RAW data differs from the baseline", "likely_cause": "environment drift", "fix_target": "escalate", "self_correctable": False},
]


def final_select(sql):
    sel = [s for s in re.split(r";", re.sub(r"--[^\n]*", "", sql)) if re.search(r"\bSELECT\b", s, re.I) and not re.match(r"\s*GRANT\b", s, re.I)]
    return sel[-1] if sel else ""


def keys_for(table, job):
    sql = "\n".join(q["query"] for q in job["sql"])
    m = re.search(r"\bMERGE\s+INTO\s+\S+.*?\bON\s+(.+?)\bWHEN\b", sql, re.I | re.S)
    if m:
        return sorted({c.split(".")[-1] for c in re.findall(r"[\w.]+(?=\s*=)", m.group(1))}), "merge_on"
    g = re.search(r"\bGROUP\s+BY\s+(.+?)\s*$", final_select(sql), re.I | re.S)
    if g:
        return [c.strip().split(".")[-1] for c in g.group(1).split(",")], "group_by"
    if table in DECLARED_UNIQUE:
        return DECLARED_UNIQUE[table], "declared_unique"
    return None, "full_row"


def context_columns(job):
    out = {}
    sql = "\n".join(q["query"] for q in job["sql"])
    for v in set(re.findall(r"\$\{context\.(\w+)\}", sql)):
        m = re.search(r"\bCASE\b[^;]*?\$\{context\." + v + r"\}.*?\bEND\s+AS\s+(\w+)", sql, re.S | re.I)
        if m:  # parameter decides a derived column
            out[v] = {"column": m.group(1), "default": job["context"][v]["default"]}
            continue
        m = re.search(r"(\w+)\s*(?:>=|<=|=|<|>)\s*'?\$\{context\." + v + r"\}", sql)
        if m:
            out[v] = {"column": m.group(1), "default": job["context"][v]["default"]}
            continue
        m = re.search(r"\$\{context\." + v + r"\}.*?\bEND\s+AS\s+(\w+)", sql, re.S)
        out[v] = {"column": m.group(1) if m else None, "default": job["context"][v]["default"]}
    return out


def build(inv, plan):
    writer = {t: n for n in inv["migration_scope"] for t in inv["jobs"][n]["writes"]}
    wave_of = {j: w["wave"] for w in plan["waves"] for j in w["jobs"]}
    tables = {}
    for i, t in enumerate(inv["target_tables"]):
        job = inv["jobs"][writer[t]]
        keys, src = keys_for(t, job)
        tables[t] = {
            "order": i, "job": writer[t], "wave": wave_of[writer[t]],
            "upstream_tables": job["reads"],
            "keys": keys, "key_source": src,
            "levels": ["L0", "L1", "L2", "L3", "L4"] + (["L5"] if t in CONSERVATION else []),
            "tolerances": {"default": "exact", "float_rel": 1e-9, "row_order": "ignored"},
            "conservation": CONSERVATION.get(t, []),
            "context_params": context_columns(job),
        }
    return {"version": 1, "levels": {
        "L0": "table exists; column names and normalized types match",
        "L1": "row count", "L2": "per-column nulls, distincts, numeric sum/min/max, date min/max",
        "L3": "sorted-row sha256; on mismatch key diff (missing/extra/changed, <=20 samples each)",
        "L4": "second isolated run gives identical L3", "L5": "conservation rules"},
        "stop_at_first_failure_per_table": True,
        "self_correction": {"max_attempts": 3, "shared_with_conversion": True, "must_shrink_failing_set": True},
        "tables": tables, "playbook": PLAYBOOK}


if __name__ == "__main__":
    inv, plan = json.load(open(sys.argv[1])), json.load(open(sys.argv[2]))
    spec = build(inv, plan)
    json.dump(spec, open(sys.argv[3], "w"), indent=2)
    for t, e in spec["tables"].items():
        print(f"{t}: wave {e['wave']} keys={e['keys']} ({e['key_source']}) levels={','.join(e['levels'])} ctx={list(e['context_params'])}")
