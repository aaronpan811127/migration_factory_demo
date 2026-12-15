#!/usr/bin/env python3
"""Generate a synthetic Talend project (Snowflake SQL jobs) and its SQLite Snowflake stand-in.

Usage: python3 tools/gen_estate.py <talend_project_dir> <sqlite_db> [--db-only]

Deterministic (fixed seed), so every sandbox rebuilds the same RAW data.

Estate:
  STG_*   staging jobs reading RAW_* tables (STG_ORDERS filters on ${context.load_date})
  INT_*   integration jobs joining staging tables
  MART_*  marts (MART_DAILY_SALES carries an inline GRANT)
  RPT_*   report job with a tJava audit component and ${context.load_date}
  ORCH_STAGING   tRunJob orchestrator for the STG jobs
  MASTER_NIGHTLY tRunJob entry job, scheduled nightly (schedules.csv)
  LEGACY_CLEANUP orphan job, not called by any orchestrator
"""
import os
import random
import sqlite3
import sys
from xml.sax.saxutils import quoteattr

SEED = 20261215
LOAD_DATE = "2026-12-01"

# ---------------------------------------------------------------- SQL jobs
JOBS = {
    "STG_CUSTOMERS": {
        "context": {},
        "queries": [
            """-- Staging: latest record per customer; drop test accounts; keep it simple
CREATE OR REPLACE TABLE STG_CUSTOMERS AS
SELECT customer_id, TRIM(UPPER(country)) AS country, segment, signup_date
FROM (
  SELECT customer_id, country, segment, signup_date,
         ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC) AS rn
  FROM RAW_CUSTOMERS
  WHERE is_test = 0
) t
WHERE rn = 1""",
        ],
    },
    "STG_PRODUCTS": {
        "context": {},
        "queries": [
            """CREATE OR REPLACE TABLE STG_PRODUCTS AS
SELECT product_id, category, COALESCE(list_price, 0) AS list_price
FROM RAW_PRODUCTS
WHERE active = 1""",
        ],
    },
    "STG_ORDERS": {
        "context": {"load_date": LOAD_DATE},
        "queries": [
            """-- Orders up to the load date; cancelled orders excluded; note: a ; inside a comment
CREATE OR REPLACE TABLE STG_ORDERS AS
SELECT order_id, customer_id, order_date, status
FROM RAW_ORDERS
WHERE status <> 'CANCELLED'
  AND order_date <= '${context.load_date}'""",
        ],
    },
    "STG_ORDER_ITEMS": {
        "context": {},
        "queries": [
            """CREATE OR REPLACE TABLE STG_ORDER_ITEMS AS
SELECT order_id, line_no, product_id, quantity, unit_price, COALESCE(discount, 0) AS discount
FROM RAW_ORDER_ITEMS
WHERE quantity > 0""",
        ],
    },
    "INT_ORDER_LINES": {
        "context": {},
        "queries": [
            """CREATE OR REPLACE TABLE INT_ORDER_LINES AS
SELECT o.order_id, o.customer_id, o.order_date, i.line_no, i.product_id, p.category,
       i.quantity, ROUND(i.quantity * i.unit_price * (1 - i.discount), 2) AS line_amount
FROM STG_ORDERS o
JOIN STG_ORDER_ITEMS i ON i.order_id = o.order_id
JOIN STG_PRODUCTS p ON p.product_id = i.product_id""",
        ],
    },
    "INT_CUSTOMER_ORDERS": {
        "context": {},
        "queries": [
            """CREATE OR REPLACE TABLE INT_CUSTOMER_ORDERS (
  customer_id INTEGER,
  order_count INTEGER,
  first_order_date VARCHAR,
  last_order_date VARCHAR
)""",
            """INSERT INTO INT_CUSTOMER_ORDERS
SELECT o.customer_id, COUNT(*) AS order_count, MIN(o.order_date), MAX(o.order_date)
FROM STG_ORDERS o
JOIN STG_CUSTOMERS c ON c.customer_id = o.customer_id
GROUP BY o.customer_id""",
        ],
    },
    "MART_DAILY_SALES": {
        "context": {},
        "queries": [
            """CREATE OR REPLACE TABLE MART_DAILY_SALES AS
SELECT order_date, category, COUNT(DISTINCT order_id) AS orders,
       SUM(quantity) AS units, ROUND(SUM(line_amount), 2) AS revenue
FROM INT_ORDER_LINES
GROUP BY order_date, category""",
            "GRANT SELECT ON TABLE MART_DAILY_SALES TO ROLE ANALYST",
        ],
    },
    "MART_CUSTOMER_LTV": {
        "context": {},
        "queries": [
            """CREATE OR REPLACE TABLE MART_CUSTOMER_LTV AS
SELECT c.customer_id, c.country, c.segment, co.order_count,
       ROUND(COALESCE(SUM(l.line_amount), 0), 2) AS lifetime_value
FROM INT_CUSTOMER_ORDERS co
JOIN STG_CUSTOMERS c ON c.customer_id = co.customer_id
LEFT JOIN INT_ORDER_LINES l ON l.customer_id = co.customer_id
GROUP BY c.customer_id, c.country, c.segment, co.order_count""",
        ],
    },
    "RPT_EXEC_SUMMARY": {
        "context": {"load_date": LOAD_DATE},
        "java_audit": True,
        "queries": [
            """CREATE OR REPLACE TABLE RPT_EXEC_SUMMARY AS
SELECT '${context.load_date}' AS report_date, s.category,
       SUM(s.orders) AS orders, ROUND(SUM(s.revenue), 2) AS revenue,
       (SELECT COUNT(*) FROM MART_CUSTOMER_LTV WHERE lifetime_value > 1000) AS high_value_customers
FROM MART_DAILY_SALES s
GROUP BY s.category""",
        ],
    },
    "LEGACY_CLEANUP": {
        "context": {},
        "queries": [
            """CREATE OR REPLACE TABLE TMP_LEGACY_EXPORT AS
SELECT customer_id, country FROM RAW_CUSTOMERS WHERE is_test = 1""",
        ],
    },
}

ORCHESTRATORS = {
    "ORCH_STAGING": ["STG_CUSTOMERS", "STG_PRODUCTS", "STG_ORDERS", "STG_ORDER_ITEMS"],
    "MASTER_NIGHTLY": ["ORCH_STAGING", "INT_ORDER_LINES", "INT_CUSTOMER_ORDERS",
                       "MART_DAILY_SALES", "MART_CUSTOMER_LTV", "RPT_EXEC_SUMMARY"],
}

SCHEDULES = [("MASTER_NIGHTLY", "0 30 2 * * ?", "Europe/Amsterdam")]


# ---------------------------------------------------------------- .item XML
def java_string(s):
    """Encode SQL the way Talend stores it: a Java string literal."""
    return '"' + s.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n") + '"'


def node(component, unique, params, x):
    lines = [f'  <node componentName="{component}" componentVersion="0.102" posX="{x}" posY="96">',
             f'    <elementParameter field="TEXT" name="UNIQUE_NAME" value="{unique}"/>']
    for field, name, value in params:
        lines.append(f'    <elementParameter field="{field}" name="{name}" value={quoteattr(value)}/>')
    lines.append("  </node>")
    return "\n".join(lines)


def item_xml(job, context, nodes):
    out = ['<?xml version="1.0" encoding="UTF-8"?>',
           '<talendfile:ProcessType xmlns:xmi="http://www.omg.org/XMI" '
           'xmlns:talendfile="platform:/resource/org.talend.model/model/TalendFile.xsd" '
           f'defaultContext="Default" jobName="{job}">',
           '  <context confirmationNeeded="false" name="Default">']
    for k, v in context.items():
        out.append(f'    <contextParameter comment="" name="{k}" prompt="{k}?" promptNeeded="false" '
                   f'type="id_String" value={quoteattr(v)}/>')
    out.append("  </context>")
    for i, (comp, unique, params) in enumerate(nodes):
        out.append(node(comp, unique, params, 64 + 160 * i))
    for a, b in zip(nodes, nodes[1:]):
        out.append(f'  <connection connectorName="SUBJOB_OK" label="OnSubjobOk" lineStyle="1" '
                   f'metaname="{a[1]}" source="{a[1]}" target="{b[1]}"/>')
    out.append("</talendfile:ProcessType>")
    return "\n".join(out) + "\n"


def write_project(project_dir):
    proc = os.path.join(project_dir, "process")
    os.makedirs(proc, exist_ok=True)
    for job, spec in JOBS.items():
        nodes = [("tSnowflakeConnection", "tSnowflakeConnection_1",
                  [("TEXT", "ACCOUNT", '"acme-eu1"'), ("TEXT", "WAREHOUSE", '"ETL_WH"'),
                   ("TEXT", "DATABASE", '"ANALYTICS"'), ("TEXT", "SCHEMA", '"PUBLIC"')])]
        for i, q in enumerate(spec["queries"], 1):
            nodes.append(("tSnowflakeRow", f"tSnowflakeRow_{i}",
                          [("TEXT", "CONNECTION", "tSnowflakeConnection_1"), ("MEMO_SQL", "QUERY", java_string(q))]))
        if spec.get("java_audit"):
            nodes.append(("tJava", "tJava_1",
                          [("MEMO_JAVA", "CODE",
                            'System.out.println("AUDIT job=" + jobName + " load_date=" + context.load_date '
                            '+ " rows=" + ((Integer)globalMap.get("tSnowflakeRow_1_NB_LINE")));')]))
        nodes.append(("tSnowflakeClose", "tSnowflakeClose_1", [("TEXT", "CONNECTION", "tSnowflakeConnection_1")]))
        with open(os.path.join(proc, f"{job}_0.1.item"), "w") as f:
            f.write(item_xml(job, spec["context"], nodes))
    for orch, children in ORCHESTRATORS.items():
        ctx = {"load_date": LOAD_DATE} if orch == "MASTER_NIGHTLY" else {}
        nodes = [("tRunJob", f"tRunJob_{i}",
                  [("PROCESS_TYPE", "PROCESS", child), ("CHECK", "TRANSMIT_WHOLE_CONTEXT", "true"),
                   ("CHECK", "DIE_ON_CHILD_ERROR", "true")])
                 for i, child in enumerate(children, 1)]
        with open(os.path.join(proc, f"{orch}_0.1.item"), "w") as f:
            f.write(item_xml(orch, ctx, nodes))
    with open(os.path.join(project_dir, "schedules.csv"), "w") as f:
        f.write("job,cron_quartz,timezone\n")
        for row in SCHEDULES:
            f.write(",".join(row) + "\n")
    with open(os.path.join(project_dir, "README.md"), "w") as f:
        f.write("# Synthetic Talend project\n\nGenerated by `tools/gen_estate.py` (seed "
                f"{SEED}). Entry job `MASTER_NIGHTLY`, scheduled in `schedules.csv`.\n"
                "`hybrid/` holds the rewritten masters produced at each wave's cutover.\n")


# ---------------------------------------------------------------- RAW data
def write_db(db_path):
    rnd = random.Random(SEED)
    os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
    if os.path.exists(db_path):
        os.remove(db_path)
    con = sqlite3.connect(db_path)
    c = con.cursor()
    c.execute("CREATE TABLE RAW_CUSTOMERS (customer_id INTEGER, country VARCHAR, segment VARCHAR, "
              "signup_date VARCHAR, is_test INTEGER, updated_at VARCHAR)")
    c.execute("CREATE TABLE RAW_PRODUCTS (product_id INTEGER, category VARCHAR, list_price REAL, active INTEGER)")
    c.execute("CREATE TABLE RAW_ORDERS (order_id INTEGER, customer_id INTEGER, order_date VARCHAR, status VARCHAR)")
    c.execute("CREATE TABLE RAW_ORDER_ITEMS (order_id INTEGER, line_no INTEGER, product_id INTEGER, "
              "quantity INTEGER, unit_price REAL, discount REAL)")
    countries = ["nl", "de ", " fr", "BE", "uk", "es"]
    segments = ["SMB", "ENTERPRISE", "CONSUMER", None]
    for cid in range(1, 301):
        versions = 1 + (cid % 7 == 0)  # some customers have two versions
        for v in range(versions):
            c.execute("INSERT INTO RAW_CUSTOMERS VALUES (?,?,?,?,?,?)",
                      (cid, rnd.choice(countries), rnd.choice(segments),
                       f"2025-{rnd.randint(1, 12):02d}-{rnd.randint(1, 28):02d}",
                       1 if cid % 53 == 0 else 0, f"2026-0{v + 1}-15 10:00:00"))
    cats = ["BIKES", "PARTS", "APPAREL", "ACCESSORIES"]
    for pid in range(1, 61):
        c.execute("INSERT INTO RAW_PRODUCTS VALUES (?,?,?,?)",
                  (pid, rnd.choice(cats), None if pid % 17 == 0 else round(rnd.uniform(5, 900), 2),
                   0 if pid % 19 == 0 else 1))
    statuses = ["SHIPPED"] * 6 + ["OPEN", "CANCELLED", "RETURNED"]
    for oid in range(1, 2501):
        day = rnd.randint(0, 40)  # 2026-11-01 .. 2026-12-11, some after the load date
        date = f"2026-11-{day + 1:02d}" if day < 30 else f"2026-12-{day - 29:02d}"
        c.execute("INSERT INTO RAW_ORDERS VALUES (?,?,?,?)",
                  (oid, rnd.randint(1, 320), date, rnd.choice(statuses)))  # some unknown customers
        for line in range(1, rnd.randint(1, 4) + 1):
            c.execute("INSERT INTO RAW_ORDER_ITEMS VALUES (?,?,?,?,?,?)",
                      (oid, line, rnd.randint(1, 60), rnd.choice([0, 1, 1, 2, 3, 5]),
                       round(rnd.uniform(5, 900), 2), rnd.choice([None, 0, 0.05, 0.1, 0.25])))
    con.commit()
    con.close()


def main(argv):
    if len(argv) < 3:
        print(__doc__)
        return 2
    project_dir, db_path = argv[1], argv[2]
    if "--db-only" not in argv:
        write_project(project_dir)
    write_db(db_path)
    print(f"estate: {len(JOBS) + len(ORCHESTRATORS)} jobs in {project_dir}; RAW tables in {db_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
