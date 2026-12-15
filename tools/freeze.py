#!/usr/bin/env python3
"""Freeze wave N after a successful cutover: copy its converter, SQL and tasks into databricks/frozen/waveN/
and write MANIFEST.json with each file's sha256 (and the converter's).

Usage: python3 tools/freeze.py N
"""
import datetime as dt
import os
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import factory as F  # noqa: E402


def main(argv):
    n = int(argv[0])
    run = F.load(F.P("out", "runs", f"wave{n}_run.json"))
    if run["result"] != "SUCCESS":
        print("refusing to freeze: cutover run did not succeed")
        return 1
    src = F.P("waves", f"wave{n}")
    dst = F.P("databricks", "frozen", f"wave{n}")
    if os.path.exists(dst):
        print(f"refusing to freeze: {dst} exists (frozen waves are never edited)")
        return 1
    os.makedirs(dst)
    shutil.copy(os.path.join(src, "convert.py"), dst)
    shutil.copytree(os.path.join(src, "sql"), os.path.join(dst, "sql"))
    shutil.copy(os.path.join(src, "tasks.json"), dst)
    if os.path.exists(os.path.join(src, "recon_overrides.json")):
        shutil.copy(os.path.join(src, "recon_overrides.json"), dst)
    files = {}
    for root, _, names in os.walk(dst):
        for name in sorted(names):
            p = os.path.join(root, name)
            files[os.path.relpath(p, dst)] = F.sha256(p)
    F.dump({"wave": n, "frozen_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
            "jobs": F.wave(n)["jobs"], "converter_sha256": files["convert.py"],
            "run_id": run["databricks_run"]["run_id"], "files": dict(sorted(files.items()))},
           os.path.join(dst, "MANIFEST.json"))
    print(f"froze wave {n}: {len(files)} files, converter sha256 {files['convert.py'][:12]}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
