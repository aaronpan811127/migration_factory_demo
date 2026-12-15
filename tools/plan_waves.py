#!/usr/bin/env python3
"""Group in-scope SQL jobs into dependency-ordered migration waves.

Usage: python3 tools/plan_waves.py <inventory.json> <out_dir> [--min-wave N]

Depth = longest path from source tables. Each depth level becomes a wave; a level with
fewer than --min-wave jobs (default 2) merges into the previous wave. Writes
<out_dir>/wave_plan.json and <out_dir>/wave_plan.md.
"""
import argparse
import json
import os


def plan(inv, min_wave=2):
    jobs = inv["jobs"]
    scope = inv["migration_scope"]
    depth = {}

    def d(n):
        if n not in depth:
            ups = [u for u in jobs[n]["depends_on_jobs"] if u in scope]
            depth[n] = 1 + max((d(u) for u in ups), default=-1)
        return depth[n]

    for n in scope:
        d(n)
    levels = {}
    for n in scope:
        levels.setdefault(depth[n], []).append(n)
    waves = []
    for lvl in sorted(levels):
        if waves and len(levels[lvl]) < min_wave:
            waves[-1]["jobs"] += levels[lvl]
            waves[-1]["depth_levels"].append(lvl)
        else:
            waves.append({"jobs": list(levels[lvl]), "depth_levels": [lvl]})
    entry = inv["entry_job"]
    out, migrated = [], []
    for i, w in enumerate(waves, 1):
        w_jobs = [n for n in scope if n in w["jobs"]]  # Talend order
        tables = [t for n in w_jobs for t in jobs[n]["writes"]]
        upstream = sorted({t for n in w_jobs for t in jobs[n]["reads"]} - set(tables))
        final = i == len(waves)
        out.append({
            "wave": i,
            "jobs": w_jobs,
            "depth_levels": w["depth_levels"],
            "target_tables": tables,
            "upstream_tables": upstream,
            "upstream_jobs": sorted({u for n in w_jobs for u in jobs[n]["depends_on_jobs"] if u not in w_jobs}),
            "risks": [r for r in inv["risks"] if r.get("job") in w_jobs],
            "entry_criteria": (["Source tables present and matching the baseline"] if i == 1 else
                               [f"Wave {i - 1} merged and tagged frozen", "Upstream tables produced by frozen waves reconcile"]) +
                              ["Converter self-checks pass", "Validation reconciles all wave tables against the Talend baseline"],
            "cutover": ({"type": "final", "detail": f"Databricks job owns the schedule; Talend trigger on `{entry}` disabled"} if final else
                        {"type": "hybrid", "detail": f"tRunJobs for this wave's jobs in `{entry}` replaced by one Databricks run-now call; Talend keeps the schedule"}),
        })
        migrated += w_jobs
    return {"entry_job": entry, "min_wave": min_wave, "depth": depth, "waves": out,
            "excluded_jobs": inv.get("orphan_jobs", [])}


def md(p):
    L = ["# Migration wave plan", "", f"Entry job `{p['entry_job']}`, minimum wave size {p['min_wave']}, {len(p['waves'])} waves.", ""]
    for w in p["waves"]:
        L += [f"## Wave {w['wave']} ({w['cutover']['type']} cutover)", "",
              f"- Depth levels: {w['depth_levels']}",
              "- Jobs: " + ", ".join(f"`{j}` (d{p['depth'][j]})" for j in w["jobs"]),
              "- Target tables: " + ", ".join(w["target_tables"]),
              "- Upstream tables: " + (", ".join(w["upstream_tables"]) or "-"),
              "- Risks: " + ("; ".join(f"{r['type']} in `{r['job']}`" for r in w["risks"]) or "none"),
              "- Entry criteria: " + "; ".join(w["entry_criteria"]),
              f"- Cutover: {w['cutover']['detail']}", ""]
    if p["excluded_jobs"]:
        L += ["## Excluded", "", "Orphan jobs (not run by the entry job) stay on Talend for owner review: " +
              ", ".join(f"`{j}`" for j in p["excluded_jobs"]), ""]
    return "\n".join(L)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("inventory")
    ap.add_argument("out")
    ap.add_argument("--min-wave", type=int, default=2)
    a = ap.parse_args()
    p = plan(json.load(open(a.inventory)), a.min_wave)
    os.makedirs(a.out, exist_ok=True)
    json.dump(p, open(os.path.join(a.out, "wave_plan.json"), "w"), indent=2)
    open(os.path.join(a.out, "wave_plan.md"), "w").write(md(p))
    for w in p["waves"]:
        print(f"wave {w['wave']}: {', '.join(w['jobs'])}")
