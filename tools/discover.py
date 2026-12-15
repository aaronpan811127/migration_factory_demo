#!/usr/bin/env python3
"""Discover Talend jobs, embedded SQL, context variables, orchestration and lineage.

Usage: python3 tools/discover.py <talend_project_dir> <out_dir>

Writes <out_dir>/inventory.json and <out_dir>/discovery_report.md.
"""
import csv
import glob
import json
import os
import re
import sys
import xml.etree.ElementTree as ET

KNOWN = {"tSnowflakeConnection", "tSnowflakeRow", "tSnowflakeClose", "tRunJob"}
CTX_RE = re.compile(r"\$\{context\.(\w+)\}")
IDENT = r"([A-Za-z_][\w.]*)"
WRITE_RES = [
    re.compile(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TRANSIENT\s+|TEMPORARY\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?" + IDENT, re.I),
    re.compile(r"\bINSERT\s+(?:OVERWRITE\s+)?INTO\s+" + IDENT, re.I),
    re.compile(r"\bMERGE\s+INTO\s+" + IDENT, re.I),
    re.compile(r"\bUPDATE\s+" + IDENT + r"\s+SET\b", re.I),
]
READ_RE = re.compile(r"\b(?:FROM|JOIN)\s+" + IDENT, re.I)
GRANT_RE = re.compile(r"^\s*GRANT\b", re.I | re.M)


def strip_comments(sql):
    return re.sub(r"--[^\n]*", "", sql)


def split_statements(sql):
    return [s.strip() for s in strip_comments(sql).split(";") if s.strip()]


def parse_item(path):
    root = ET.parse(path).getroot()
    name = re.sub(r"_\d+\.\d+\.item$", "", os.path.basename(path))
    ctx = {}
    for cp in root.iter("contextParameter"):
        ctx[cp.get("name")] = {"type": cp.get("type"), "default": cp.get("value")}
    comps = []
    for node in root.iter("node"):
        params = {p.get("name"): p.get("value") for p in node.iter("elementParameter")}
        comps.append({"component": node.get("componentName"), "unique_name": params.get("UNIQUE_NAME"),
                      "params": {k: v for k, v in params.items() if k != "UNIQUE_NAME"}})
    order = [c.get("source") for c in root.iter("connection")]
    if order:
        last = [c.get("target") for c in root.iter("connection")][-1]
        order.append(last)
    return name, ctx, comps, order


def lineage(statements):
    writes, reads = [], []
    for st in statements:
        w = set()
        for r in WRITE_RES:
            w.update(m.upper() for m in r.findall(st))
        for t in sorted(w):
            if t not in writes:
                writes.append(t)
        for t in READ_RE.findall(st):
            t = t.upper()
            if t not in reads and not t.startswith("("):
                reads.append(t)
    return writes, reads


def discover(project, out):
    jobs = {}
    for path in sorted(glob.glob(os.path.join(project, "process", "*.item"))):
        name, ctx, comps, order = parse_item(path)
        sql, children, risks = [], [], []
        for c in comps:
            comp = c["component"]
            if comp == "tSnowflakeRow":
                sql.append({"component": c["unique_name"], "query": c["params"].get("QUERY", "")})
            elif comp == "tRunJob":
                children.append(c["params"]["PROCESS"])
            if comp not in KNOWN:
                risks.append({"type": "unsupported_component", "component": comp, "unique_name": c["unique_name"],
                              "detail": (c["params"].get("CODE") or "")[:200]})
        statements = [s for q in sql for s in split_statements(q["query"])]
        writes, reads = lineage(statements)
        reads = [t for t in reads if t not in writes]
        used_ctx = sorted({v for q in sql for v in CTX_RE.findall(q["query"])})
        for v in used_ctx:
            risks.append({"type": "context_in_sql", "variable": v, "default": ctx.get(v, {}).get("default")})
        for st in statements:
            if GRANT_RE.match(st):
                risks.append({"type": "grant_statement", "statement": st})
        for q in sql:
            if any(";" in m for m in re.findall(r"--([^\n]*)", q["query"])):
                risks.append({"type": "comment_contains_semicolon", "component": q["component"]})
        jobs[name] = {
            "file": os.path.relpath(path, project),
            "type": "orchestrator" if children else "sql",
            "components": [{"component": c["component"], "unique_name": c["unique_name"]} for c in comps],
            "execution_order": order,
            "context": ctx,
            "context_used_in_sql": used_ctx,
            "sql": sql,
            "statements": statements,
            "children": children,
            "writes": writes,
            "reads": reads,
            "risks": risks,
        }

    schedules = []
    sched_path = os.path.join(project, "schedules.csv")
    if os.path.exists(sched_path):
        with open(sched_path) as f:
            schedules = list(csv.DictReader(f))

    writer = {}
    for n, j in jobs.items():
        for t in j["writes"]:
            writer.setdefault(t, []).append(n)
    for n, j in jobs.items():
        j["depends_on_jobs"] = sorted({w for t in j["reads"] for w in writer.get(t, []) if w != n})

    def flatten(n, seen=()):
        if n in seen:
            raise ValueError(f"tRunJob cycle at {n}")
        j = jobs[n]
        if j["type"] == "sql":
            return [n]
        return [s for c in j["children"] for s in flatten(c, seen + (n,))]

    called = {c for j in jobs.values() for c in j["children"]}
    roots = [n for n, j in jobs.items() if j["type"] == "orchestrator" and n not in called]
    orchestrations = {n: flatten(n) for n, j in jobs.items() if j["type"] == "orchestrator"}
    entry = schedules[0]["job"] if schedules else (roots[0] if roots else None)
    reachable = set(orchestrations.get(entry, []))
    orphans = sorted(n for n, j in jobs.items() if j["type"] == "sql" and n not in called)

    violations = []
    for o, seq in orchestrations.items():
        pos = {n: i for i, n in enumerate(seq)}
        for n in seq:
            for d in jobs[n]["depends_on_jobs"]:
                if d in pos and pos[d] > pos[n]:
                    violations.append({"orchestration": o, "job": n, "depends_on": d, "detail": "upstream runs later"})
                elif d not in pos and o == entry:  # sub-orchestrators legitimately rely on siblings
                    violations.append({"orchestration": o, "job": n, "depends_on": d, "detail": "upstream not in orchestration"})

    sources = sorted({t for j in jobs.values() for t in j["reads"] if t not in writer})
    target_tables = sorted({t for n in reachable for t in jobs[n]["writes"]},
                           key=lambda t: next(i for i, n in enumerate(orchestrations[entry]) if t in jobs[n]["writes"]))
    risks = [dict(r, job=n) for n, j in jobs.items() for r in j["risks"]]
    risks += [{"type": "orphan_job", "job": n, "detail": "not called by any tRunJob; excluded from migration"} for n in orphans]
    risks += [dict(v, type="ordering_violation") for v in violations]

    inv = {
        "project": os.path.abspath(project),
        "entry_job": entry,
        "jobs": jobs,
        "sql_jobs": sorted(n for n, j in jobs.items() if j["type"] == "sql"),
        "orchestrations": orchestrations,
        "root_orchestrators": roots,
        "schedule": schedules,
        "lineage": {"table_writers": writer, "source_tables": sources,
                    "edges": [{"from": d, "to": n} for n, j in sorted(jobs.items()) for d in j["depends_on_jobs"]]},
        "target_tables": target_tables,
        "migration_scope": [n for n in orchestrations.get(entry, [])],
        "orphan_jobs": orphans,
        "ordering_violations": violations,
        "risks": risks,
    }
    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, "inventory.json"), "w") as f:
        json.dump(inv, f, indent=2)
    with open(os.path.join(out, "discovery_report.md"), "w") as f:
        f.write(report(inv))
    return inv


def report(inv):
    jobs = inv["jobs"]
    L = ["# Discovery report", "",
         f"Entry job: `{inv['entry_job']}`. Schedule: " +
         ", ".join(f"`{s['job']}` `{s['cron_quartz']}` ({s['timezone']})" for s in inv["schedule"]), "",
         f"{len(jobs)} jobs: {len(inv['sql_jobs'])} SQL, {len(jobs) - len(inv['sql_jobs'])} orchestrators. "
         f"{len(inv['migration_scope'])} SQL jobs in migration scope, {len(inv['target_tables'])} target tables.", "",
         "## Jobs", "", "| Job | Type | Components | Reads | Writes | Context in SQL |", "|---|---|---|---|---|---|"]
    for n, j in sorted(jobs.items()):
        comps = ", ".join(sorted({c["component"] for c in j["components"]}))
        L.append(f"| `{n}` | {j['type']} | {comps} | {', '.join(j['reads']) or '-'} | {', '.join(j['writes']) or '-'} | {', '.join(j['context_used_in_sql']) or '-'} |")
    L += ["", "## Orchestration (Talend sequential order)", ""]
    for o, seq in inv["orchestrations"].items():
        L.append(f"- `{o}`: " + " → ".join(f"`{s}`" for s in seq))
    L += ["", "## Job dependencies (from lineage)", ""]
    for e in inv["lineage"]["edges"]:
        L.append(f"- `{e['from']}` → `{e['to']}`")
    L += ["", f"Source tables: {', '.join(inv['lineage']['source_tables'])}", "", "## Risks", ""]
    for r in inv["risks"]:
        detail = {k: v for k, v in r.items() if k not in ("type", "job")}
        L.append(f"- **{r['type']}** `{r.get('job', '')}`: {json.dumps(detail)}")
    L += ["", "## Ordering check", "",
          "No ordering violations: Talend's sequential order respects every data dependency." if not inv["ordering_violations"]
          else f"{len(inv['ordering_violations'])} violations listed above."]
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    inv = discover(sys.argv[1], sys.argv[2])
    print(f"{len(inv['jobs'])} jobs, {len(inv['target_tables'])} target tables, {len(inv['risks'])} risks")
