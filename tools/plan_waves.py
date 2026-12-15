#!/usr/bin/env python3
"""Plan dependency-ordered migration waves from the discovery inventory.

Usage: python3 tools/plan_waves.py out/discovery/inventory.json out/waves [--min-wave N]
Groups migrated SQL jobs by dependency depth; a trailing level smaller than MIN_WAVE merges into the
previous wave. Writes wave_plan.json and wave_plan.md.
"""
import json
import os
import sys

MIN_WAVE = 2


def plan(inv, min_wave=MIN_WAVE):
    depth = inv["lineage"]["depth"]
    order = {n: i for i, n in enumerate(inv["migrated_jobs"])}
    levels = {}
    for n in inv["migrated_jobs"]:
        levels.setdefault(depth[n], []).append(n)
    groups = [sorted(levels[d], key=order.get) for d in sorted(levels)]
    # merge small trailing levels into the previous wave
    while len(groups) > 1 and len(groups[-1]) < min_wave:
        last = groups.pop()
        groups[-1] += last
    waves = []
    migrated_before = set()
    entry = inv["entry_job"]
    for i, jobs in enumerate(groups, 1):
        final = i == len(groups)
        tables = [t for n in jobs for t in inv["jobs"][n]["writes"]]
        upstream = sorted({t for n in jobs for t in inv["jobs"][n]["reads"]} - set(tables))
        risks = [r for r in inv["risks"] if r.get("job") in jobs]
        staying = [n for n in inv["migrated_jobs"] if n not in migrated_before and n not in jobs]
        waves.append({
            "wave": i,
            "jobs": jobs,
            "tables": tables,
            "depths": sorted({depth[n] for n in jobs}),
            "upstream_tables": upstream,
            "upstream_waves": sorted({w["wave"] for w in waves if set(w["tables"]) & set(upstream)}),
            "risks": risks,
            "final": final,
            "entry_criteria": ["base branch contains frozen waves 1..%d" % (i - 1) if i > 1 else "framework and baseline on base branch",
                               "previous wave cut over and reconciled end to end" if i > 1 else "rebuilt databases reconcile to baseline",
                               "upstream tables owned by migrated waves or source tables: " + (", ".join(upstream) or "none")],
            "cutover": ({"mode": "final", "detail": f"Databricks job talend_migration_wave{i} (all waves) takes the "
                         f"schedule; Talend trigger on {entry} disabled"} if final else
                        {"mode": "hybrid", "detail": f"{entry} calls Databricks run-now on talend_migration_wave{i} "
                         f"(waves 1..{i}) and keeps tRunJobs only for: {', '.join(staying)}"}),
            "talend_remaining_after": staying,
        })
        migrated_before |= set(jobs)
    return {"entry_job": entry, "min_wave": min_wave, "waves": waves,
            "not_migrated": inv["orphans"], "schedule": inv["schedule"]}


def md(p):
    L = ["# Wave plan", "", f"Entry job `{p['entry_job']}`, MIN_WAVE={p['min_wave']}, {len(p['waves'])} waves. "
         f"Not migrated (orphans, decommission candidates): {', '.join(p['not_migrated']) or 'none'}.", ""]
    for w in p["waves"]:
        L += [f"## Wave {w['wave']}{' (final)' if w['final'] else ''}", "",
              f"- Jobs: {', '.join(f'`{j}`' for j in w['jobs'])} (depth {', '.join(map(str, w['depths']))})",
              f"- Tables: {', '.join(w['tables'])}",
              f"- Upstream tables: {', '.join(w['upstream_tables'])} (from waves {', '.join(map(str, w['upstream_waves'])) or 'source'})",
              f"- Risks: {'; '.join(r['type'] + ' ' + r['job'] for r in w['risks']) or 'none'}",
              f"- Entry criteria: {'; '.join(w['entry_criteria'])}",
              f"- Cutover ({w['cutover']['mode']}): {w['cutover']['detail']}",
              f"- Still on Talend after cutover: {', '.join(w['talend_remaining_after']) or 'nothing'}", ""]
    return "\n".join(L)


def main(argv):
    if len(argv) < 3:
        print(__doc__)
        return 2
    mw = int(argv[argv.index("--min-wave") + 1]) if "--min-wave" in argv else MIN_WAVE
    with open(argv[1]) as f:
        inv = json.load(f)
    p = plan(inv, mw)
    os.makedirs(argv[2], exist_ok=True)
    with open(os.path.join(argv[2], "wave_plan.json"), "w") as f:
        json.dump(p, f, indent=2)
    with open(os.path.join(argv[2], "wave_plan.md"), "w") as f:
        f.write(md(p))
    print(f"waves: {len(p['waves'])}: " + " | ".join(",".join(w["jobs"]) for w in p["waves"]))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
