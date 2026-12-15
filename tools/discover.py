#!/usr/bin/env python3
"""Discover a Talend project: jobs, components, SQL, context, tRunJob calls, schedule, lineage, risks.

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

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import sqlutil  # noqa: E402

HANDLED = {"tSnowflakeConnection", "tSnowflakeRow", "tSnowflakeClose", "tRunJob"}


def java_unstring(v):
    """Decode a Talend Java string literal ("...") into its text."""
    v = v.strip()
    if len(v) >= 2 and v[0] == '"' and v[-1] == '"':
        v = v[1:-1]
        out, i = [], 0
        while i < len(v):
            if v[i] == "\\" and i + 1 < len(v):
                nxt = v[i + 1]
                out.append({"n": "\n", "t": "\t", '"': '"', "\\": "\\"}.get(nxt, nxt))
                i += 2
            else:
                out.append(v[i])
                i += 1
        return "".join(out)
    return v


def parse_item(path):
    root = ET.parse(path).getroot()
    job = root.get("jobName") or re.sub(r"_\d+\.\d+\.item$", "", os.path.basename(path))
    context = {}
    for ctx in root.iter("context"):
        if ctx.get("name") == root.get("defaultContext", "Default"):
            for p in ctx.iter("contextParameter"):
                context[p.get("name")] = p.get("value")
    nodes = {}
    for n in root.iter("node"):
        params = {e.get("name"): e.get("value") for e in n.iter("elementParameter")}
        uname = params.get("UNIQUE_NAME")
        nodes[uname] = {"name": uname, "type": n.get("componentName"), "posX": int(n.get("posX", 0)),
                        "params": params}
    # order components by following trigger connections from the start node, fall back to posX
    succ, has_pred = {}, set()
    for c in root.iter("connection"):
        succ.setdefault(c.get("source"), []).append(c.get("target"))
        has_pred.add(c.get("target"))
    order, seen = [], set()
    starts = sorted([u for u in nodes if u not in has_pred], key=lambda u: nodes[u]["posX"])
    stack = list(reversed(starts))
    while stack:
        u = stack.pop()
        if u in seen or u not in nodes:
            continue
        seen.add(u)
        order.append(u)
        for t in reversed(sorted(succ.get(u, []), key=lambda t: nodes.get(t, {}).get("posX", 0))):
            stack.append(t)
    order += sorted([u for u in nodes if u not in seen], key=lambda u: nodes[u]["posX"])
    components = []
    for i, u in enumerate(order):
        n = nodes[u]
        comp = {"order": i, "name": u, "type": n["type"]}
        if n["type"] == "tSnowflakeRow":
            comp["query"] = java_unstring(n["params"].get("QUERY", ""))
        elif n["type"] == "tRunJob":
            comp["process"] = n["params"].get("PROCESS")
        elif n["type"] == "tJava":
            comp["code"] = n["params"].get("CODE", "")
        components.append(comp)
    return job, {"file": os.path.relpath(path), "context": context, "components": components}


def flatten(job, jobs, stack=()):
    if job in stack:
        raise ValueError(f"tRunJob cycle: {' -> '.join(stack + (job,))}")
    j = jobs[job]
    if j["type"] != "orchestrator":
        return [job]
    seq = []
    for child in j["children"]:
        if child not in jobs:
            continue
        seq += flatten(child, jobs, stack + (job,))
    return seq


def discover(project_dir):
    jobs = {}
    for path in sorted(glob.glob(os.path.join(project_dir, "process", "**", "*.item"), recursive=True)):
        name, j = parse_item(path)
        jobs[name] = j
    risks = []
    for name, j in jobs.items():
        sql = [c["query"] for c in j["components"] if c["type"] == "tSnowflakeRow"]
        j["sql"] = sql
        j["children"] = [c["process"] for c in j["components"] if c["type"] == "tRunJob"]
        j["type"] = "orchestrator" if j["children"] and not sql else "sql"
        reads, writes = set(), set()
        for q in sql:
            r, w = sqlutil.lineage(q)
            reads |= r
            writes |= w
        j["reads"], j["writes"] = sorted(reads - writes), sorted(writes)
        j["context_used"] = sorted({x for q in sql for x in sqlutil.context_refs(q)})
        j["statements"] = sum(len(sqlutil.split_statements(q)) for q in sql)
        jr = []
        for c in j["components"]:
            if c["type"] not in HANDLED:
                jr.append({"type": "unhandled_component", "component": c["type"], "name": c["name"],
                           "detail": (c.get("code") or "")[:200],
                           "mitigation": "tJava audit print -> runner --audit" if c["type"] == "tJava" else "manual"})
        for x in j["context_used"]:
            jr.append({"type": "context_in_sql", "param": x, "default": j["context"].get(x),
                       "mitigation": "{{x}} + --param x={{job.parameters.x}}; fixed date default should become "
                                     "{{job.trigger.time.iso_date}} at go-live" if "date" in x else
                                     "{{x}} + --param x={{job.parameters.x}}"})
            if x not in j["context"]:
                jr.append({"type": "context_undeclared", "param": x})
        for q in sql:
            for s in sqlutil.split_statements(q):
                if sqlutil.GRANT_RE.match(s):
                    jr.append({"type": "grant_in_sql", "statement": s,
                               "mitigation": "kept (no-op in sim); move to IaC at go-live"})
        for r in jr:
            r["job"] = name
        j["risks"] = jr
        risks += jr

    producers = {}
    for name, j in jobs.items():
        for t in j["writes"]:
            producers.setdefault(t, []).append(name)
    for t, ps in producers.items():
        if len(ps) > 1:
            risks.append({"type": "multiple_writers", "table": t, "jobs": ps})
    all_reads = {t for j in jobs.values() for t in j["reads"]}
    source_tables = sorted(t for t in all_reads if t not in producers)

    # schedule
    schedule = None
    sched_path = os.path.join(project_dir, "schedules.csv")
    schedules = []
    if os.path.exists(sched_path):
        with open(sched_path) as f:
            schedules = list(csv.DictReader(f))
    if schedules:
        schedule = schedules[0]
    entry = schedule["job"] if schedule else next((n for n, j in jobs.items() if j["type"] == "orchestrator"
                                                    and not any(n in o["children"] for o in jobs.values())), None)

    orchestrations = {n: flatten(n, jobs) for n, j in jobs.items() if j["type"] == "orchestrator"}
    reachable = set()

    def walk(n):
        reachable.add(n)
        for c in jobs.get(n, {}).get("children", []):
            walk(c)
    for s in schedules:
        walk(s["job"])
    orphans = sorted(n for n in jobs if n not in reachable)
    for n in orphans:
        risks.append({"type": "orphan_job", "job": n, "detail": "not reachable from any scheduled job; not migrated"})

    migrated = orchestrations.get(entry, [])
    # dependencies among migrated SQL jobs (producer must be migrated too)
    deps = {}
    edges = []
    for n in migrated:
        d = set()
        for t in jobs[n]["reads"]:
            for p in producers.get(t, []):
                if p != n and p in migrated:
                    d.add(p)
                    edges.append({"from_job": p, "to_job": n, "table": t})
        deps[n] = sorted(d)
    depth = {}

    def dep_depth(n):
        if n not in depth:
            depth[n] = 0 if not deps[n] else 1 + max(dep_depth(p) for p in deps[n])
        return depth[n]
    for n in migrated:
        dep_depth(n)
    violations = []
    pos = {n: i for i, n in enumerate(migrated)}
    for e in edges:
        if pos[e["from_job"]] > pos[e["to_job"]]:
            violations.append(e)
            risks.append({"type": "ordering_violation", **e})
    target_tables = []
    for n in sorted(migrated, key=lambda n: (depth[n], pos[n])):
        target_tables += [t for t in jobs[n]["writes"] if t not in target_tables]

    return {
        "project": os.path.abspath(project_dir).split(os.sep)[-1],
        "entry_job": entry,
        "schedule": schedule,
        "schedules": schedules,
        "jobs": jobs,
        "orchestrations": orchestrations,
        "migrated_jobs": migrated,
        "source_tables": source_tables,
        "target_tables": target_tables,
        "lineage": {"producers": producers, "edges": edges, "depends_on": deps, "depth": depth},
        "risks": risks,
        "orphans": orphans,
        "ordering_violations": violations,
    }


def report(inv):
    L = [f"# Discovery report: `{inv['project']}`", "",
         f"- Entry job: `{inv['entry_job']}`; schedule: `{inv['schedule']['cron_quartz']}` "
         f"({inv['schedule']['timezone']})" if inv["schedule"] else f"- Entry job: `{inv['entry_job']}` (no schedule)",
         f"- Jobs: {len(inv['jobs'])} ({sum(j['type'] == 'sql' for j in inv['jobs'].values())} SQL, "
         f"{sum(j['type'] == 'orchestrator' for j in inv['jobs'].values())} orchestrators)",
         f"- Migrated (in entry orchestration): {len(inv['migrated_jobs'])}; orphans: {', '.join(inv['orphans']) or 'none'}",
         f"- Source tables: {', '.join(inv['source_tables'])}",
         f"- Target tables: {', '.join(inv['target_tables'])}",
         f"- Talend sequential order respects data dependencies: "
         f"{'yes' if not inv['ordering_violations'] else 'NO: ' + str(inv['ordering_violations'])}", "",
         "## Jobs", "", "| Job | Type | Depth | Components | Reads | Writes | Context | Depends on |",
         "|---|---|---|---|---|---|---|---|"]
    for n, j in inv["jobs"].items():
        comps = ", ".join(c["type"] for c in j["components"])
        L.append(f"| `{n}` | {j['type']} | {inv['lineage']['depth'].get(n, '-')} | {comps} | "
                 f"{', '.join(j['reads']) or '-'} | {', '.join(j['writes']) or ', '.join(j['children']) or '-'} | "
                 f"{', '.join(f'{k}={v}' for k, v in j['context'].items()) or '-'} | "
                 f"{', '.join(inv['lineage']['depends_on'].get(n, [])) or '-'} |")
    L += ["", "## Orchestrations (flattened)", ""]
    for o, seq in inv["orchestrations"].items():
        L.append(f"- `{o}`: {' → '.join(seq)}")
    L += ["", "## Conversion risks", "", "| Job | Risk | Detail | Mitigation |", "|---|---|---|---|"]
    for r in inv["risks"]:
        detail = r.get("detail") or r.get("param") or r.get("statement") or r.get("table") or r.get("component") or ""
        L.append(f"| `{r.get('job', '-')}` | {r['type']} | {str(detail).replace('|', '/')[:120]} | {r.get('mitigation', '-')} |")
    return "\n".join(L) + "\n"


def main(argv):
    if len(argv) != 3:
        print(__doc__)
        return 2
    inv = discover(argv[1])
    os.makedirs(argv[2], exist_ok=True)
    with open(os.path.join(argv[2], "inventory.json"), "w") as f:
        json.dump(inv, f, indent=2)
    with open(os.path.join(argv[2], "discovery_report.md"), "w") as f:
        f.write(report(inv))
    print(f"discovery: {len(inv['jobs'])} jobs, {len(inv['migrated_jobs'])} migrated, {len(inv['risks'])} risks, "
          f"ordering violations: {len(inv['ordering_violations'])}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
