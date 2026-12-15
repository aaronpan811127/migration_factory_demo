"""SQLite stand-in for Snowflake: statement translation, script execution, fingerprints and profiles."""
import hashlib
import json
import os
import re
import sqlite3
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import sqlutil  # noqa: E402

CREATE_OR_REPLACE_RE = re.compile(
    r"^\s*CREATE\s+OR\s+REPLACE\s+(?:TRANSIENT\s+)?TABLE\s+([A-Za-z_][\w$.]*)", re.I)


def connect(db):
    con = sqlite3.connect(db, timeout=60)
    con.execute("PRAGMA busy_timeout = 60000")
    return con


def translate(stmt):
    """Snowflake statement -> list of SQLite statements."""
    if sqlutil.GRANT_RE.match(stmt):
        return []  # GRANT/REVOKE: no-op in the simulation
    m = CREATE_OR_REPLACE_RE.match(stmt)
    if m:
        table = sqlutil.norm_table(m.group(1))
        rest = stmt[m.end():]
        return [f"DROP TABLE IF EXISTS {table}", f"CREATE TABLE {table}{rest}"]
    stmt = re.sub(r"\bCREATE\s+TRANSIENT\s+TABLE\b", "CREATE TABLE", stmt, flags=re.I)
    return [stmt]


def execute_script(db, sql):
    """Run a Snowflake SQL script (already parameter-substituted). Returns per-statement results."""
    stmts = sqlutil.split_statements(sql)
    con = connect(db)
    results = []
    try:
        for s in stmts:
            for t in translate(s):
                cur = con.execute(t)
                results.append({"statement": t.split("\n")[0][:100], "rowcount": cur.rowcount})
            if not translate(s):
                results.append({"statement": s.split("\n")[0][:100], "rowcount": 0, "noop": True})
        con.commit()
    finally:
        con.close()
    return results


def normalize_type(decl):
    d = (decl or "").upper()
    if "INT" in d:
        return "INT"
    if any(x in d for x in ("CHAR", "CLOB", "TEXT")):
        return "TEXT"
    if any(x in d for x in ("REAL", "FLOA", "DOUB")):
        return "REAL"
    if d == "":
        return "ANY"
    return "NUMERIC"


def norm_value(v):
    if isinstance(v, float):
        return repr(round(v, 9))
    return v


def table_exists(con, table):
    return con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND upper(name)=upper(?)",
                       (table,)).fetchone() is not None


def columns(con, table):
    return [(r[1].lower(), normalize_type(r[2])) for r in con.execute(f"PRAGMA table_info({table})")]


def _rows(con, table):
    return [tuple(norm_value(v) for v in r) for r in con.execute(f"SELECT * FROM {table}")]


def _row_key(r):
    return json.dumps(r, default=str)


def fingerprint(db, table):
    con = connect(db)
    try:
        if not table_exists(con, table):
            return {"table": table, "exists": False}
        rows = sorted(_rows(con, table), key=_row_key)
        h = hashlib.sha256()
        for r in rows:
            h.update(_row_key(r).encode())
            h.update(b"\n")
        return {"table": table, "exists": True, "row_count": len(rows),
                "columns": [list(c) for c in columns(con, table)], "sha256": h.hexdigest()}
    finally:
        con.close()


def profile(db, table, spec_entry=None):
    """L2 profile (per column) and per-key row hashes."""
    con = connect(db)
    try:
        if not table_exists(con, table):
            return {"table": table, "exists": False}
        cols = columns(con, table)
        prof = {}
        for name, typ in cols:
            q = (f"SELECT SUM(CASE WHEN {name} IS NULL THEN 1 ELSE 0 END), COUNT(DISTINCT {name}), "
                 f"MIN({name}), MAX({name}) FROM {table}")
            nulls, distinct, mn, mx = con.execute(q).fetchone()
            p = {"nulls": nulls or 0, "distinct": distinct, "min": norm_value(mn), "max": norm_value(mx)}
            if typ in ("INT", "REAL", "NUMERIC", "ANY"):
                numeric = con.execute(f"SELECT COUNT(*) FROM {table} WHERE {name} IS NOT NULL AND "
                                      f"typeof({name}) NOT IN ('integer','real')").fetchone()[0] == 0
                if numeric:
                    p["sum"] = norm_value(con.execute(f"SELECT TOTAL({name}) FROM {table}").fetchone()[0])
            prof[name] = p
        keys = (spec_entry or {}).get("keys")
        names = [c[0] for c in cols]
        key_hashes = {}
        for r in _rows(con, table):
            if keys and all(k in names for k in keys):
                k = _row_key([r[names.index(c)] for c in keys])
            else:
                k = hashlib.sha256(_row_key(r).encode()).hexdigest()[:16]
            key_hashes.setdefault(k, []).append(hashlib.sha256(_row_key(r).encode()).hexdigest())
        key_hashes = {k: hashlib.sha256("|".join(sorted(v)).encode()).hexdigest()[:20] for k, v in key_hashes.items()}
        return {"table": table, "exists": True, "columns": prof, "keys": keys if keys else None,
                "key_hashes": key_hashes}
    finally:
        con.close()


def scalar(db, sql):
    con = connect(db)
    try:
        return con.execute(sql).fetchone()[0]
    finally:
        con.close()
