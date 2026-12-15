#!/usr/bin/env python3
"""Build the reconciliation spec from the inventory and wave plan.

Usage: python3 tools/recon_design.py out/discovery/inventory.json out/waves/wave_plan.json out/recon
Writes out/recon/recon_spec.json (recon_approach.md is maintained by hand next to it).
"""
import json
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import sqlutil  # noqa: E402

LEVELS = ["L0", "L1", "L2", "L3", "L4", "L5"]
# Declared unique columns (from the Talend job designs / data contracts), used when no MERGE ON / GROUP BY.
DECLARED_KEYS = {
    "STG_CUSTOMERS": ["customer_id"],
    "STG_PRODUCTS": ["product_id"],
    "STG_ORDERS": ["order_id"],
    "STG_ORDER_ITEMS": ["order_id", "line_no"],
    "INT_ORDER_LINES": ["order_id", "line_no"],
}
CONSERVATION = [
    {"name": "daily_sales_units_eq_order_lines", "table": "MART_DAILY_SALES", "type": "sum_eq",
     "left": {"table": "MART_DAILY_SALES", "expr": "SUM(units)"},
     "right": {"table": "INT_ORDER_LINES", "expr": "SUM(quantity)"}, "tolerance": {"abs": 0}},
    {"name": "daily_sales_revenue_eq_order_lines", "table": "MART_DAILY_SALES", "type": "sum_eq",
     "left": {"table": "MART_DAILY_SALES", "expr": "SUM(revenue)"},
     "right": {"table": "INT_ORDER_LINES", "expr": "SUM(line_amount)"},
     "tolerance": {"abs": 0, "abs_per_left_row": 0.005,
                   "why": "each MART row is ROUND(...,2) of its group, so rounding can drift by <= 0.005 per row"}},
    {"name": "exec_summary_orders_eq_daily_sales", "table": "RPT_EXEC_SUMMARY", "type": "sum_eq",
     "left": {"table": "RPT_EXEC_SUMMARY", "expr": "SUM(orders)"},
     "right": {"table": "MART_DAILY_SALES", "expr": "SUM(orders)"}, "tolerance": {"abs": 0}},
    {"name": "order_lines_le_items", "table": "INT_ORDER_LINES", "type": "count_le",
     "left": {"table": "INT_ORDER_LINES", "expr": "COUNT(*)"},
     "right": {"table": "STG_ORDER_ITEMS", "expr": "COUNT(*)"}, "tolerance": {"abs": 0}},
]

GROUP_BY_RE = re.compile(r"\bGROUP\s+BY\s+(.+?)(?:\bHAVING\b|\bORDER\s+BY\b|\bQUALIFY\b|$)", re.I | re.S)
MERGE_ON_RE = re.compile(r"\bMERGE\s+INTO\s+\S+.*?\bON\s+(.+?)\bWHEN\b", re.I | re.S)


CTX_FILTER_RE = re.compile(r"(\w+)\s*(?:<=|>=|<>|!=|=|<|>)\s*'?\$\{context\.\w+\}", re.I)
CTX_SELECT_RE = re.compile(r"'?\$\{context\.\w+\}'?\s+AS\s+(\w+)", re.I)


def context_columns(sql_list):
    cols = set()
    for q in sql_list:
        q = sqlutil.strip_comments(q)
        cols |= {c.lower() for c in CTX_FILTER_RE.findall(q)}
        cols |= {c.lower() for c in CTX_SELECT_RE.findall(q)}
    return sorted(cols)


def derive_keys(table, sql_list):
    stmts = [s for q in sql_list for s in sqlutil.split_statements(q)]
    for s in reversed(stmts):
        _, w = sqlutil.lineage(s)
        if table not in w:
            continue
        m = MERGE_ON_RE.search(s)
        if m:
            cols = re.findall(r"\b\w+\.(\w+)\s*=", m.group(1))
            if cols:
                return [c.lower() for c in cols], "merge_on"
        m = GROUP_BY_RE.search(s)
        if m and "(" not in m.group(1):
            return [c.strip().split(".")[-1].lower() for c in m.group(1).split(",")], "group_by"
    if table in DECLARED_KEYS:
        return DECLARED_KEYS[table], "declared_unique"
    return None, "full_row"


def build(inv, plan):
    owning = {t: w["wave"] for w in plan["waves"] for t in w["tables"]}
    producer = {t: ps[0] for t, ps in inv["lineage"]["producers"].items()}
    tables = []
    for t in inv["target_tables"]:
        job = producer[t]
        j = inv["jobs"][job]
        keys, src = derive_keys(t, j["sql"])
        upstream = [r for r in j["reads"]]
        tables.append({
            "table": t,
            "job": job,
            "owning_wave": owning[t],
            "lineage_order": inv["target_tables"].index(t),
            "upstream_tables": upstream,
            "keys": keys,
            "key_source": src,
            "levels": LEVELS if any(c["table"] == t for c in CONSERVATION) else LEVELS[:5],
            "tolerances": {"numeric": "exact", "float_rel": 1e-9, "row_order": "ignored"},
            "conservation": [c for c in CONSERVATION if c["table"] == t],
            "context_params": {p: j["context"].get(p) for p in j["context_used"]},
            "context_columns": context_columns(j["sql"]),
        })
    return {"version": 1, "levels": {
        "L0": "structure: table exists; column names and normalized types match",
        "L1": "volume: row count matches",
        "L2": "profile: per column nulls, distinct; numeric sum/min/max; date min/max",
        "L3": "content: sorted-row sha256; on mismatch key-level diff (missing/extra/changed, 20 samples)",
        "L4": "idempotency: a second run gives identical L3 results",
        "L5": "conservation: lineage rules between tables (optional)"},
        "max_attempts": 3, "max_samples": 20, "tables": tables}


def main(argv):
    if len(argv) != 4:
        print(__doc__)
        return 2
    inv = json.load(open(argv[1]))
    plan = json.load(open(argv[2]))
    spec = build(inv, plan)
    os.makedirs(argv[3], exist_ok=True)
    with open(os.path.join(argv[3], "recon_spec.json"), "w") as f:
        json.dump(spec, f, indent=2)
    for t in spec["tables"]:
        print(f"{t['table']:22} wave {t['owning_wave']} keys={t['keys']} ({t['key_source']}) levels={','.join(t['levels'])}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
