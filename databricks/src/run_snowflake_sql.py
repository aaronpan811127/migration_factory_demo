#!/usr/bin/env python3
"""Databricks spark_python_task: run one converted Talend job's SQL on Snowflake.

  run_snowflake_sql.py --sql-file <path> [--param name=value ...] [--audit]

{{name}} placeholders in the SQL are replaced by --param values (job parameters are passed as
--param x={{job.parameters.x}} and resolved by Databricks). Unresolved placeholders fail the task.
Credentials come from the Databricks secret scope `snowflake` (account, user, password, role,
warehouse, database, schema). The local simulator imports run() with a SQLite executor instead.
"""
import argparse
import datetime
import re
import sys

PH_RE = re.compile(r"\{\{\s*(\w+)\s*\}\}")


def split_statements(sql):
    sql = re.sub(r"--[^\n]*", "", sql)
    return [s.strip() for s in sql.split(";") if s.strip()]


def render(sql, params):
    missing = sorted(set(PH_RE.findall(sql)) - set(params))
    if missing:
        raise ValueError(f"unresolved parameters: {missing}")
    return PH_RE.sub(lambda m: str(params[m.group(1)]), sql)


def run(sql_text, params, execute, audit=None, log=print):
    stmts = split_statements(render(sql_text, params))
    if not stmts:
        raise ValueError("empty SQL")
    for st in stmts:
        execute(st)
    if audit:
        log(f"[AUDIT] {audit} loaded at {datetime.datetime.utcnow():%Y-%m-%d %H:%M:%S}")
    return len(stmts)


def parse_params(items):
    out = {}
    for it in items or []:
        k, _, v = it.partition("=")
        out[k] = v
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--sql-file", required=True)
    ap.add_argument("--param", action="append")
    ap.add_argument("--audit")
    a = ap.parse_args(argv)
    import snowflake.connector  # provided by the task's PyPI library
    from pyspark.dbutils import DBUtils  # noqa: F401  (Databricks runtime)
    from pyspark.sql import SparkSession
    dbutils = DBUtils(SparkSession.builder.getOrCreate())

    def s(k):
        return dbutils.secrets.get("snowflake", k)

    con = snowflake.connector.connect(account=s("account"), user=s("user"), password=s("password"),
                                      role=s("role"), warehouse=s("warehouse"), database=s("database"),
                                      schema=s("schema"))
    cur = con.cursor()
    try:
        with open(a.sql_file) as f:
            n = run(f.read(), parse_params(a.param), cur.execute, a.audit)
        print(f"executed {n} statements from {a.sql_file}")
    finally:
        cur.close()
        con.close()


if __name__ == "__main__":
    sys.exit(main())
