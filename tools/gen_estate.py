#!/usr/bin/env python3
"""Generate a synthetic Talend project (Snowflake SQL jobs) and a SQLite Snowflake stand-in.

Usage: python3 tools/gen_estate.py [--db-only] <talend_project_dir> <sqlite_db>

Deterministic (fixed seed). Writes:
  <talend_project_dir>/process/<job>_0.1.item   Talend job XML
  <talend_project_dir>/schedules.csv            job,cron_quartz,timezone
  <sqlite_db>                                   RAW_* source tables

Edge cases deliberately included: a tJava audit component, ${context.x} inside SQL,
an inline GRANT, a '--' comment containing ';', a multi-statement query and an orphan job.
"""
import os
import random
import sqlite3
import sys
from xml.sax.saxutils import quoteattr

SEED = 42

# job name -> (layer, list of SQL queries (one per tSnowflakeRow), extra components)
SQL_JOBS = {
    "STG_load_customers": [
        """CREATE OR REPLACE TABLE STG_CUSTOMERS AS
SELECT customer_id, UPPER(TRIM(first_name)) AS first_name, UPPER(TRIM(last_name)) AS last_name,
       LOWER(email) AS email, country, CAST(signup_date AS DATE) AS signup_date
FROM RAW_CUSTOMERS
WHERE customer_id IS NOT NULL"""
    ],
    "STG_load_products": [
        """CREATE OR REPLACE TABLE STG_PRODUCTS AS
SELECT product_id, product_name, category, CAST(unit_price AS NUMBER(12,2)) AS unit_price
FROM RAW_PRODUCTS"""
    ],
    "STG_load_orders": [
        """-- incremental window; driven by context.load_start_date
CREATE OR REPLACE TABLE STG_ORDERS AS
SELECT order_id, customer_id, CAST(order_date AS DATE) AS order_date, UPPER(status) AS status
FROM RAW_ORDERS
WHERE order_date >= '${context.load_start_date}' AND status <> 'test'"""
    ],
    "STG_load_order_items": [
        """CREATE OR REPLACE TABLE STG_ORDER_ITEMS AS
SELECT order_item_id, order_id, product_id, quantity, CAST(discount AS NUMBER(5,2)) AS discount
FROM RAW_ORDER_ITEMS
WHERE quantity > 0"""
    ],
    "INT_order_lines": [
        """CREATE OR REPLACE TABLE INT_ORDER_LINES AS
SELECT o.order_id, o.customer_id, o.order_date, i.product_id, p.category, i.quantity,
       ROUND(i.quantity * p.unit_price * (1 - i.discount), 2) AS line_amount
FROM STG_ORDERS o
JOIN STG_ORDER_ITEMS i ON i.order_id = o.order_id
JOIN STG_PRODUCTS p ON p.product_id = i.product_id
WHERE o.status IN ('SHIPPED', 'DELIVERED')"""
    ],
    "INT_customer_orders": [
        """CREATE OR REPLACE TABLE INT_CUSTOMER_ORDERS AS
SELECT c.customer_id, c.country, COUNT(DISTINCT l.order_id) AS order_count,
       ROUND(SUM(l.line_amount), 2) AS total_amount, MIN(l.order_date) AS first_order_date,
       MAX(l.order_date) AS last_order_date
FROM STG_CUSTOMERS c
JOIN INT_ORDER_LINES l ON l.customer_id = c.customer_id
GROUP BY c.customer_id, c.country"""
    ],
    "MART_daily_sales": [
        """CREATE OR REPLACE TABLE MART_DAILY_SALES AS
SELECT order_date, category, COUNT(DISTINCT order_id) AS orders, SUM(quantity) AS units,
       ROUND(SUM(line_amount), 2) AS revenue
FROM INT_ORDER_LINES
GROUP BY order_date, category"""
    ],
    "MART_customer_ltv": [
        """CREATE OR REPLACE TABLE MART_CUSTOMER_LTV (
  customer_id NUMBER, country VARCHAR, ltv NUMBER(14,2), segment VARCHAR
)""",
        """INSERT INTO MART_CUSTOMER_LTV
SELECT customer_id, country, total_amount AS ltv,
       CASE WHEN total_amount >= ${context.vip_threshold} THEN 'VIP'
            WHEN order_count >= 3 THEN 'REPEAT' ELSE 'STANDARD' END AS segment
FROM INT_CUSTOMER_ORDERS""",
    ],
    "RPT_exec_summary": [
        """-- exec KPI rollup; one row per country; refreshed nightly
CREATE OR REPLACE TABLE RPT_EXEC_SUMMARY AS
SELECT l.country, COUNT(*) AS customers, ROUND(SUM(l.ltv), 2) AS total_ltv,
       SUM(CASE WHEN l.segment = 'VIP' THEN 1 ELSE 0 END) AS vip_customers,
       (SELECT ROUND(SUM(revenue), 2) FROM MART_DAILY_SALES) AS company_revenue
FROM MART_CUSTOMER_LTV l
GROUP BY l.country;
GRANT SELECT ON TABLE RPT_EXEC_SUMMARY TO ROLE ANALYST"""
    ],
    # orphan: not called by any orchestrator
    "LEGACY_cleanup_tmp": [
        """CREATE OR REPLACE TABLE TMP_LEGACY_ORDERS AS
SELECT * FROM RAW_ORDERS WHERE status = 'test'"""
    ],
}

TJAVA = {
    "MART_daily_sales": 'System.out.println("[AUDIT] MART_daily_sales loaded at " + TalendDate.getDate("yyyy-MM-dd HH:mm:ss"));'
}

CONTEXT = {
    "load_start_date": ("id_String", "2024-01-01"),
    "vip_threshold": ("id_Integer", "2000"),
    "sf_warehouse": ("id_String", "ETL_WH"),
}

ORCHESTRATORS = {
    "orch_staging": ["STG_load_customers", "STG_load_products", "STG_load_orders", "STG_load_order_items"],
    "orch_marts": ["INT_order_lines", "INT_customer_orders", "MART_daily_sales", "MART_customer_ltv", "RPT_exec_summary"],
    "master_nightly": ["orch_staging", "orch_marts"],
}

SCHEDULES = [("master_nightly", "0 0 2 * * ?", "America/New_York")]

HEADER = """<?xml version="1.0" encoding="UTF-8"?>
<talendfile:ProcessType xmlns:xmi="http://www.omg.org/XMI" xmlns:talendfile="platform:/resource/org.talend.model/model/TalendFile.xsd" xmi:version="2.0" defaultContext="Default" jobType="Standard">
"""


def _param(name, value, field="TEXT"):
    return f'    <elementParameter field="{field}" name="{name}" value={quoteattr(value)}/>\n'


def _node(component, unique, params, x):
    out = f'  <node componentName="{component}" componentVersion="0.102" offsetLabelX="0" offsetLabelY="0" posX="{x}" posY="96">\n'
    out += _param("UNIQUE_NAME", unique)
    for p in params:
        out += _param(*p)
    return out + "  </node>\n"


def _context(names):
    out = '  <context confirmationNeeded="false" name="Default">\n'
    for n in names:
        t, v = CONTEXT[n]
        out += f'    <contextParameter comment="" name="{n}" prompt="{n}?" promptNeeded="false" type="{t}" value={quoteattr(v)}/>\n'
    return out + "  </context>\n"


def _connections(uniques):
    out = ""
    for a, b in zip(uniques, uniques[1:]):
        out += f'  <connection connectorName="SUBJOB_OK" label="OnSubjobOk" lineStyle="1" metaname="{a}" offsetLabelX="0" offsetLabelY="0" source="{a}" target="{b}"/>\n'
    return out


def sql_job_xml(name, queries):
    body = _context(list(CONTEXT))
    uniques, x = [], 64
    conn = "tSnowflakeConnection_1"
    body += _node("tSnowflakeConnection", conn, [
        ("ACCOUNT", "context.sf_account"), ("USER", "context.sf_user"),
        ("WAREHOUSE", "context.sf_warehouse"), ("DB", "ANALYTICS"), ("SCHEMA_DB", "PUBLIC")], x)
    uniques.append(conn)
    for i, q in enumerate(queries, 1):
        x += 160
        u = f"tSnowflakeRow_{i}"
        body += _node("tSnowflakeRow", u, [("USE_EXISTING_CONNECTION", "true", "CHECK"),
                                           ("CONNECTION", conn, "COMPONENT_LIST"),
                                           ("QUERY", q, "MEMO_SQL")], x)
        uniques.append(u)
    if name in TJAVA:
        x += 160
        body += _node("tJava", "tJava_1", [("CODE", TJAVA[name], "MEMO_JAVA")], x)
        uniques.append("tJava_1")
    x += 160
    body += _node("tSnowflakeClose", "tSnowflakeClose_1", [("CONNECTION", conn, "COMPONENT_LIST")], x)
    uniques.append("tSnowflakeClose_1")
    return HEADER + body + _connections(uniques) + "</talendfile:ProcessType>\n"


def orch_job_xml(name, children):
    body = _context(list(CONTEXT))
    uniques, x = [], 64
    for i, child in enumerate(children, 1):
        u = f"tRunJob_{i}"
        body += _node("tRunJob", u, [("PROCESS", child, "PROCESS_TYPE"),
                                     ("TRANSMIT_WHOLE_CONTEXT", "true", "CHECK"),
                                     ("DIE_ON_CHILD_ERROR", "true", "CHECK")], x)
        uniques.append(u)
        x += 160
    return HEADER + body + _connections(uniques) + "</talendfile:ProcessType>\n"


def write_project(root):
    proc = os.path.join(root, "process")
    os.makedirs(proc, exist_ok=True)
    for name, queries in SQL_JOBS.items():
        with open(os.path.join(proc, f"{name}_0.1.item"), "w") as f:
            f.write(sql_job_xml(name, queries))
    for name, children in ORCHESTRATORS.items():
        with open(os.path.join(proc, f"{name}_0.1.item"), "w") as f:
            f.write(orch_job_xml(name, children))
    with open(os.path.join(root, "schedules.csv"), "w") as f:
        f.write("job,cron_quartz,timezone\n")
        for row in SCHEDULES:
            f.write(",".join(row) + "\n")


def seed_db(path):
    rnd = random.Random(SEED)
    if os.path.exists(path):
        os.remove(path)
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    db = sqlite3.connect(path)
    c = db.cursor()
    c.execute("CREATE TABLE RAW_CUSTOMERS (customer_id NUMBER, first_name VARCHAR, last_name VARCHAR, email VARCHAR, country VARCHAR, signup_date VARCHAR)")
    c.execute("CREATE TABLE RAW_PRODUCTS (product_id NUMBER, product_name VARCHAR, category VARCHAR, unit_price NUMBER(12,2))")
    c.execute("CREATE TABLE RAW_ORDERS (order_id NUMBER, customer_id NUMBER, order_date VARCHAR, status VARCHAR)")
    c.execute("CREATE TABLE RAW_ORDER_ITEMS (order_item_id NUMBER, order_id NUMBER, product_id NUMBER, quantity NUMBER, discount NUMBER(5,2))")
    firsts = ["ana", "ben", "chloe", "dev", "eli", "fatima", "gus", "hana", "ivan", "jun", "kai", "lena"]
    lasts = ["smith", "garcia", "chen", "okafor", "muller", "rossi", "kim", "patel", "silva", "nguyen"]
    countries = ["US", "DE", "FR", "JP", "BR", "IN", "GB"]
    for cid in range(1, 201):
        fn, ln = rnd.choice(firsts), rnd.choice(lasts)
        fn_out = f"  {fn.title()} " if rnd.random() < 0.2 else fn.title()
        c.execute("INSERT INTO RAW_CUSTOMERS VALUES (?,?,?,?,?,?)",
                  (cid, fn_out, ln.title(), f"{fn}.{ln}{cid}@Example.com", rnd.choice(countries),
                   f"2023-{rnd.randint(1, 12):02d}-{rnd.randint(1, 28):02d}"))
    c.execute("INSERT INTO RAW_CUSTOMERS VALUES (NULL,'Ghost','Row','ghost@example.com','US','2023-01-01')")
    cats = ["electronics", "home", "garden", "toys", "books"]
    for pid in range(1, 31):
        c.execute("INSERT INTO RAW_PRODUCTS VALUES (?,?,?,?)",
                  (pid, f"Product {pid:03d}", rnd.choice(cats), round(rnd.uniform(3, 400), 2)))
    statuses = ["shipped"] * 5 + ["delivered"] * 4 + ["cancelled", "pending", "test"]
    item_id = 1
    for oid in range(1, 1201):
        month = rnd.randint(1, 18)  # 2023-07 .. 2024-12
        y, m = (2023, month + 6) if month <= 6 else (2024, month - 6)
        c.execute("INSERT INTO RAW_ORDERS VALUES (?,?,?,?)",
                  (oid, rnd.randint(1, 200), f"{y}-{m:02d}-{rnd.randint(1, 28):02d}", rnd.choice(statuses)))
        for _ in range(rnd.randint(1, 4)):
            qty = rnd.choice([0, 1, 1, 1, 2, 2, 3, 5])
            c.execute("INSERT INTO RAW_ORDER_ITEMS VALUES (?,?,?,?,?)",
                      (item_id, oid, rnd.randint(1, 30), qty, rnd.choice([0, 0, 0, 0.05, 0.1, 0.25])))
            item_id += 1
    db.commit()
    db.close()


def main():
    args = [x for x in sys.argv[1:] if x != "--db-only"]
    if len(args) != 2:
        sys.exit(__doc__)
    if "--db-only" not in sys.argv:
        write_project(args[0])
    seed_db(args[1])
    print(f"seeded {args[1]}" + ("" if "--db-only" in sys.argv else f"; wrote {len(SQL_JOBS) + len(ORCHESTRATORS)} jobs to {args[0]}"))


if __name__ == "__main__":
    main()
