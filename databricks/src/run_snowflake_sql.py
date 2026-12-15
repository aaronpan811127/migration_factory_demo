#!/usr/bin/env python3
"""Databricks task: run a Snowflake SQL file.

Usage (spark_python_task parameters):
  run_snowflake_sql.py --sql-file <path> [--param name=value ...] [--secret-scope snowflake]
                       [--audit] [--job-name NAME] [--sim-db <sqlite db>]

Real mode: credentials from the Databricks secret scope (keys: account, user, password, warehouse,
database, schema, role) and snowflake-connector-python. Simulation mode (--sim-db or $SFSIM_DB):
runs against the SQLite stand-in, with CREATE OR REPLACE TABLE as drop + create and GRANT/REVOKE as
no-ops.

Self-contained (only this file is uploaded to the workspace), so it carries its own splitter.
"""
import argparse
import os
import re
import sys
import time

PARAM_RE = re.compile(r"\{\{\s*([A-Za-z_][A-Za-z0-9_]*)\s*\}\}")
GRANT_RE = re.compile(r"^\s*(GRANT|REVOKE)\b", re.I)
CREATE_OR_REPLACE_RE = re.compile(r"^\s*CREATE\s+OR\s+REPLACE\s+(?:TRANSIENT\s+)?TABLE\s+([A-Za-z_][\w$.]*)", re.I)
WRITE_RE = re.compile(r"\b(?:CREATE\s+(?:OR\s+REPLACE\s+)?TABLE|INSERT\s+INTO|MERGE\s+INTO)\s+([A-Za-z_][\w$.]*)", re.I)


class SqlTaskError(Exception):
    pass


def strip_comments(sql):
    out, i, n = [], 0, len(sql)
    while i < n:
        ch = sql[i]
        if ch == "'":
            j = i + 1
            while j < n:
                if sql[j] == "'" and j + 1 < n and sql[j + 1] == "'":
                    j += 2
                    continue
                if sql[j] == "'":
                    break
                j += 1
            out.append(sql[i:j + 1])
            i = j + 1
        elif sql.startswith("--", i):
            j = sql.find("\n", i)
            i = n if j < 0 else j
        elif sql.startswith("/*", i):
            j = sql.find("*/", i + 2)
            i = n if j < 0 else j + 2
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def split_statements(sql):
    """Strip comments before splitting on ; (a ; inside a comment must not split)."""
    sql = strip_comments(sql)
    stmts, cur, in_str = [], [], False
    for ch in sql:
        if ch == "'":
            in_str = not in_str
        if ch == ";" and not in_str:
            stmts.append("".join(cur))
            cur = []
        else:
            cur.append(ch)
    stmts.append("".join(cur))
    return [s.strip() for s in stmts if s.strip()]


def render(sql, params):
    missing = sorted({m for m in PARAM_RE.findall(sql) if m not in params})
    if missing:
        raise SqlTaskError(f"undeclared parameters: {', '.join(missing)}")
    return PARAM_RE.sub(lambda m: str(params[m.group(1)]), sql)


def sim_translate(stmt):
    if GRANT_RE.match(stmt):
        return []
    m = CREATE_OR_REPLACE_RE.match(stmt)
    if m:
        t = m.group(1).split(".")[-1].upper()
        return [f"DROP TABLE IF EXISTS {t}", f"CREATE TABLE {t}{stmt[m.end():]}"]
    return [stmt]


def run_sim(db, stmts):
    import sqlite3
    con = sqlite3.connect(db, timeout=60)
    con.execute("PRAGMA busy_timeout = 60000")
    out = []
    try:
        for s in stmts:
            for t in sim_translate(s):
                cur = con.execute(t)
                out.append({"statement": t.split("\n")[0][:100], "rowcount": cur.rowcount})
        con.commit()
        return out, con
    except Exception:
        con.rollback()
        con.close()
        raise


def run_snowflake(scope, stmts):  # pragma: no cover - needs a real workspace
    import snowflake.connector  # noqa: F401
    from pyspark.dbutils import DBUtils  # type: ignore
    from pyspark.sql import SparkSession  # type: ignore
    dbutils = DBUtils(SparkSession.builder.getOrCreate())
    get = lambda k: dbutils.secrets.get(scope, k)  # noqa: E731
    con = snowflake.connector.connect(account=get("account"), user=get("user"), password=get("password"),
                                      warehouse=get("warehouse"), database=get("database"),
                                      schema=get("schema"), role=get("role"))
    out = []
    cur = con.cursor()
    for s in stmts:
        cur.execute(s)
        out.append({"statement": s.split("\n")[0][:100], "rowcount": cur.rowcount, "query_id": cur.sfqid})
    return out, con


def parse(argv):
    p = argparse.ArgumentParser()
    p.add_argument("--sql-file", required=True)
    p.add_argument("--param", action="append", default=[])
    p.add_argument("--secret-scope", default="snowflake")
    p.add_argument("--audit", action="store_true")
    p.add_argument("--job-name", default=None)
    p.add_argument("--sim-db", default=os.environ.get("SFSIM_DB"))
    return p.parse_args(argv)


def run(argv, sql_path_resolver=None):
    """Run the task; returns a result dict. Raises SqlTaskError / driver errors on failure."""
    a = parse(argv)
    params = {}
    for kv in a.param:
        if "=" not in kv:
            raise SqlTaskError(f"bad --param {kv!r}")
        k, v = kv.split("=", 1)
        if PARAM_RE.search(v):
            raise SqlTaskError(f"parameter {k} not resolved by the job: {v}")
        params[k] = v
    path = sql_path_resolver(a.sql_file) if sql_path_resolver else a.sql_file
    with open(path) as f:
        sql = f.read()
    stmts = split_statements(render(sql, params))
    if not stmts:
        raise SqlTaskError(f"empty SQL file {a.sql_file}")
    t0 = time.time()
    if a.sim_db:
        results, con = run_sim(a.sim_db, stmts)
    else:
        results, con = run_snowflake(a.secret_scope, stmts)
    log = []
    if a.audit:
        written = [m.group(1).split(".")[-1].upper() for s in stmts for m in [WRITE_RE.search(s)] if m]
        rows = None
        if written:
            cur = con.cursor()
            cur.execute(f"SELECT COUNT(*) FROM {written[-1]}")
            rows = cur.fetchone()[0]
        log.append(f"AUDIT job={a.job_name or os.path.basename(a.sql_file)[:-4]} "
                   f"load_date={params.get('load_date')} rows={rows}")
    con.close()
    return {"sql_file": a.sql_file, "statements": results, "params": params, "log": log,
            "duration_s": round(time.time() - t0, 3)}


def main(argv=None):
    r = run(sys.argv[1:] if argv is None else argv)
    for line in r["log"]:
        print(line)
    print(f"OK {len(r['statements'])} statements in {r['duration_s']}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
