#!/usr/bin/env python3
"""Snowflake stand-in on SQLite: statement translation, execution, fingerprints and profiles.

Translation (emulates Snowflake semantics SQLite lacks):
  CREATE OR REPLACE TABLE x ...  -> DROP TABLE IF EXISTS x; CREATE TABLE x ...
  CAST(e AS DATE)                -> DATE(e)            (SQLite DATE affinity would yield an integer)
  GRANT ...                      -> no-op (logged)
Real mode (--mode real) is not available in this run's framework: both systems are simulated.
"""
import hashlib
import json
import re
import sqlite3

COR_RE = re.compile(r"^\s*CREATE\s+OR\s+REPLACE\s+TABLE\s+([\w.]+)", re.I)
CAST_DATE_RE = re.compile(r"CAST\s*\(\s*([^()]+?)\s+AS\s+DATE\s*\)", re.I)
GRANT_RE = re.compile(r"^\s*GRANT\b", re.I)


def strip_comments(sql):
    return re.sub(r"--[^\n]*", "", sql)


def split_statements(sql):
    """Strip -- comments first (they may contain ';'), then split on ';'."""
    return [s.strip() for s in strip_comments(sql).split(";") if s.strip()]


def translate(stmt):
    if GRANT_RE.match(stmt):
        return []
    stmt = CAST_DATE_RE.sub(r"DATE(\1)", stmt)
    m = COR_RE.match(stmt)
    if m:
        return [f"DROP TABLE IF EXISTS {m.group(1)}", COR_RE.sub(f"CREATE TABLE {m.group(1)}", stmt, count=1)]
    return [stmt]


def connect(db):
    return sqlite3.connect(db)


def execute_sql(db, sql, log=None):
    """Run a script of Snowflake statements against the SQLite db. Returns statements executed."""
    stmts = split_statements(sql)
    if not stmts:
        raise ValueError("empty SQL")
    con = connect(db)
    n = 0
    try:
        for st in stmts:
            tr = translate(st)
            if not tr and log:
                log(f"sfsim: no-op {st.split()[0].upper()}: {st[:80]}")
            for t in tr:
                con.execute(t)
                n += 1
        con.commit()
    finally:
        con.close()
    return n


def tables(db):
    con = connect(db)
    try:
        return [r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
    finally:
        con.close()


def norm_type(t):
    t = (t or "").upper()
    if t.startswith(("NUMBER", "NUMERIC", "DECIMAL", "INT", "REAL", "FLOAT", "DOUBLE")):
        return "NUMBER"
    if t.startswith(("VARCHAR", "TEXT", "STRING", "CHAR")):
        return "VARCHAR"
    if t.startswith("DATE"):
        return "DATE"
    return t or "ANY"


def norm_value(v):
    if isinstance(v, float):
        if v == int(v) and abs(v) < 1e15:
            return str(int(v))
        return format(v, ".10g")  # floats compare at ~1e-9 relative
    if v is None:
        return "\\N"
    return str(v)


def row_hash(row):
    return hashlib.sha256("\x1f".join(norm_value(v) for v in row).encode()).hexdigest()[:16]


def columns(db, table):
    con = connect(db)
    try:
        return [(r[1], norm_type(r[2])) for r in con.execute(f"PRAGMA table_info({table})")]
    finally:
        con.close()


def rows(db, table):
    con = connect(db)
    try:
        return con.execute(f"SELECT * FROM {table}").fetchall()
    finally:
        con.close()


def fingerprint(db, table):
    cols = columns(db, table)
    if not cols:
        return {"exists": False}
    rs = rows(db, table)
    h = hashlib.sha256("\n".join(sorted(row_hash(r) for r in rs)).encode()).hexdigest()
    return {"exists": True, "row_count": len(rs), "columns": [list(c) for c in cols], "sha256": h}


def profile(db, table, spec_entry=None):
    """L2 column stats plus per-key row hashes (keys from the spec entry, else the full row)."""
    cols = columns(db, table)
    if not cols:
        return {"exists": False}
    rs = rows(db, table)
    names = [c[0] for c in cols]
    stats = {}
    for i, (name, typ) in enumerate(cols):
        vals = [r[i] for r in rs]
        nn = [v for v in vals if v is not None]
        s = {"nulls": len(vals) - len(nn), "distinct": len(set(nn))}
        nums = [v for v in nn if isinstance(v, (int, float))]
        if nums and len(nums) == len(nn):
            s.update(sum=round(float(sum(nums)), 6), min=min(nums), max=max(nums))
        elif typ == "DATE" or (nn and all(isinstance(v, str) and re.fullmatch(r"\d{4}-\d\d-\d\d", v) for v in nn)):
            s.update(min=min(nn) if nn else None, max=max(nn) if nn else None)
        stats[name] = s
    keys = (spec_entry or {}).get("keys") or names
    idx = [names.index(k) for k in keys if k in names]
    per_key = {}
    for r in rs:
        k = "|".join(norm_value(r[i]) for i in idx)
        per_key.setdefault(k, []).append(row_hash(r))
    per_key = {k: ",".join(sorted(v)) for k, v in per_key.items()}
    return {"exists": True, "keys": keys, "columns": stats, "row_hashes": per_key}


if __name__ == "__main__":
    import sys
    db, t = sys.argv[1], sys.argv[2]
    print(json.dumps(fingerprint(db, t), indent=2))
