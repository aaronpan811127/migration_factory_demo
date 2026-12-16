---
name: wave-migration
description: Procedures for the Talend → Databricks Workflows migration factory - planning dependency-ordered waves, designing the reconciliation spec and playbook, and running one wave (setup, convert, validate, review, execute and freeze) in a wave session, including incremental re-runs and skill feedback. Use in the wave-plan, recon-design, framework and skill-update steps and in every wave session.
---

# Wave migration

The procedures the migration workflow points to. The workflow's steps own outputs, paths, git rules, the
status protocol, frozen files and attempt limits; on a conflict they win (note it). Never edit `.claude/skills/`.

Placeholders: `<run>` run ID (UTC `YYYYMMDD-HHMM`), `N` wave number, `<mode flags>` = `--mode real|sim --env <path>`
as set by the `connections` step (omit for sim). Commits: `[<step id>] <summary>` (wave sessions: `[waveN][<stage>] …`),
ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## 1. Plan waves (`wave-plan` step)

- `python3 tools/plan_waves.py out/discovery/inventory.json out/waves --min-wave <n>` (default 2).
- Group the SQL jobs by dependency depth so each wave's upstream tables are already migrated; levels smaller than
  the minimum wave size merge into the previous wave.
- `wave_plan.json` per wave: jobs, tables, risks, entry criteria, cutover. Waves before the last are hybrid (their
  tRunJobs in the Talend master are replaced by a Databricks run-now); the last disables the Talend trigger.
- `wave_plan.md`: a readable table of the same.
- **Incremental** (the `repo` step's mode, see §6): frozen waves 1..K are kept as they are; new waves start at K+1
  and contain only the jobs on the run's list. A changed job already in a frozen wave is re-migrated in a new wave
  with `"supersedes": {"wave": <k>, "task_key": "<job>"}`. Removed jobs go in `"removed": [...]`.

## 2. Reconciliation design (`recon-design` step)

Follow the `reconciliation` skill when present (same spec format); otherwise:

- Generate `out/recon/recon_spec.json` with `python3 tools/recon_spec.py out/discovery/inventory.json out/waves/wave_plan.json out/recon/recon_spec.json`, and write `out/recon/recon_approach.md`.
- Levels, in order (a table stops at its first failure):
  - **L0** table exists; columns and normalized types match.
  - **L1** row count.
  - **L2** per column: nulls, distincts, numeric sum/min/max, date min/max.
  - **L3** sorted-row sha256; on mismatch a key diff (missing/extra/changed, ≤20 samples each).
  - **L4** a second isolated run gives an identical L3.
  - **L5** (optional) conservation, e.g. a MART total equals its INT source total.
- Keys: `MERGE … ON`, `GROUP BY` or declared unique columns, else the full row. Tolerances: exact; floats rel 1e-9;
  order ignored. Baseline tables Talend doesn't reproduce run-to-run are L2-only.
- Spec entry per table: wave, upstream tables, keys (and source), levels, tolerances, conservation rules, context params.
- Playbook (signature → cause → fix target):

  | Signature | Likely cause | Fix target |
  |---|---|---|
  | Missing table, or 0 rows after SUCCESS | empty SQL / bad statement split | SQL emission |
  | L0 | `CREATE OR REPLACE` rewrite or types | DDL / sfsim |
  | L1 exact multiple | double INSERT or wrong `depends_on` | dependency mapping |
  | L2 only on `${context.x}`-filtered columns | parameter mapping | parameter mapping |
  | L3 keys missing/extra | that job's SQL rewrite | the job's SQL rewrite |
  | L4 | write mode | write mode |

  Several fail: fix the earliest in lineage first.
- Escalate (not self-correctable): rebuilt databases or RAW data differ from the baseline; a frozen wave's table
  changed; the fix needs editing output SQL, the baseline, a tolerance or frozen files.
- Self-correction: each attempt must shrink the failing set (table × level); at most 3, shared with conversion.
- **Incremental:** keep existing spec entries unchanged; add entries only for new or changed tables. Append an
  `## Incremental <run>` section to `recon_approach.md` instead of rewriting it.

## 3. Framework conventions (`framework` step)

- Converter `convert.py N --frozen databricks/frozen --wave-dir waves/waveN --out databricks/jobs/waveN.json`: writes
  wave N's jobs to `waves/waveN/{sql/,tasks.json}` and merges `databricks/frozen/wave1..N-1/tasks.json` as is,
  **skipping tasks that a later wave supersedes or that `wave_plan.json` lists as removed**. Frozen files are never edited.
- Self-checks (non-zero exit, reasons in `waves/waveN/conversion_log.json`): unhandled component, Talend syntax left,
  empty SQL, undeclared parameter, `depends_on` ≠ lineage.
- Tasks: `spark_python_task` running `/Workspace/Shared/talend_migration/src/run_snowflake_sql.py --sql-file …sql/<job>.sql`,
  `snowflake-connector-python`, secret scope `snowflake`, single-node job cluster, `max_retries: 1`, failure email.
- Mapping: `${context.x}` → `{{x}}` in SQL plus `--param x={{job.parameters.x}}`; lineage → `depends_on`; tJava audit →
  `--audit`; Quartz trigger → `schedule` on the final wave only.
- Lessons: strip `--` comments before splitting on `;`; fail on empty SQL; monotonic job IDs; append monitor lines with `is not None`.

## 4. Wave session (one wave, on `factory/<run>/wave-N`)

Rules: push only to the wave branch; never open or merge PRs; never edit `databricks/frozen/`, `out/baseline/`, the
shared spec or `.claude/skills/`; cut over only after review approval (or a skip with all checks passed).

**Status protocol.** At each stage change write `out/status/waveN.json`
`{stage: setup|convert|validate|review|revise|execute, state: running|waiting|done|failed|blocked, attempt, failing_checks, detail, updated_at}`,
commit `[waveN][<stage>] <state>`, push, and end the reply with
`WAVE-STATUS wave=N stage=… state=… attempt=… commit=<sha>`. `waiting` = waiting for the user.

**Skill feedback.** Throughout, append to `out/skill_feedback/waveN.md` (commit with the stage's next commit):
- departures from this skill and why (including conflicts where the workflow's step won);
- fixes that worked: signature, cause, rule changed, attempt, commit;
- new playbook rows (signature → cause → fix target) not in §2;
- instructions that were unclear, wrong or missing.
Write `none` if there is nothing. Never edit this skill directly; §7 turns feedback into a reviewed PR.

### 4.1 Setup
- `git clone <repo> migration_factory_demo && cd migration_factory_demo && git checkout factory/<run>/wave-N`.
- Plan the session's steps `setup`, `convert`, `validate`, `review`, `execute`.
- Prove push access with a status commit; else `stage=setup state=failed detail=no-git-access`.
- `python3 tools/execute.py N --rebuild --prepare-only <mode flags>` must reconcile cleanly; else `stage=setup state=blocked`.

### 4.2 Convert
- Wave 1: `mkdir -p waves/wave1 && cp tools/convert.py waves/wave1/convert.py`. Wave N: copy `databricks/frozen/wave(N-1)/convert.py`
  (in an incremental run, the last frozen wave's copy).
- `python3 waves/waveN/convert.py N --frozen databricks/frozen --wave-dir waves/waveN --out databricks/jobs/waveN.json`.
- Failed self-checks: fix the converter copy (never the output) and reconvert; at most 3 attempts, then `state=failed`.
- Log each change in `out/conversion/converter_changes.md`: job, cause, rule, attempt, backport candidates (differences
  the fix would make on frozen waves, not applied), SHA, `diff -u`.
- Commit each attempt `[waveN][convert] attempt <n>` and push.

### 4.3 Validate and self-correct
- `python3 tools/validate.py N <mode flags>`: static checks, two isolated runs, reconcile wave N's and earlier waves'
  tables (unchanged); writes `out/validation/waveN.json` and `out/recon/waveN_attempt<k>.json`. Exit 0 = pass.
- On failure take the first failure in lineage order with `self_correctable: true`, change its `fix_target` rule in
  `waves/waveN/convert.py`, reconvert, revalidate, log it. A fix that needs a shared file (`databricks/src/`,
  `tools/*.py`) is not self-correctable in the wave: escalate it, and record the proposed change (file, diff,
  signature) in `converter_changes.md` and the skill feedback, for §8.
- Stop with `stage=validate state=failed` (reason and remaining failures in `detail`) when an attempt doesn't shrink
  `failing_set`, the limit is hit, or the next failure isn't self-correctable.
- A SUCCESS run writing no tables is a failure. Never edit output SQL, the baseline, the spec, tolerances or frozen tasks to pass.
- Commit each attempt `[waveN][validate] attempt <k>: <n> failing` and push.

### 4.4 Review
- Write `out/review/waveN.md`: jobs, reconciliation, attempts, converter diff, branch link
  `https://github.com/<owner>/<repo>/compare/main...factory/<run>/wave-N`, escalations, risks, backports, superseded tasks.
- `sys_workflow_request_input` on the session's `review` step: **Approve cutover**, **Request changes** (free text),
  **Block wave**. Recommend Approve only if every check passed. Without the tool, ask in the conversation.
  Unattended: record `skipped`, continuing only if every check passed.
- While open: push `review/waiting` and end the turn. Change request (here or forwarded from the wave PR): push
  `revise/running`, reconvert, `validate.py N`, commit `[waveN][revise] round <n>`, ask again (outside the 3 attempts).
- Approved tolerance changes go in `waves/waveN/recon_overrides.json`, never the shared spec.
- Approve/skip: commit `[waveN][review] approved|skipped`, push `review/done`. Block: commit `[waveN][review] blocked`
  with the reason, push `review/blocked`, don't cut over.

### 4.5 Execute and freeze
- Only after approval (or skip). Deploy (create or reset), retire the previous hybrid job, rewrite the Talend master
  (`talend_project/hybrid/<master>_waveN.json`; trigger disabled on the final wave).
- `python3 tools/execute.py N [task_key ...] <mode flags>`; each task key injects one transient fault (sim only).
  Prod stand-in: rebuilt `sim/prod_snowflake.db`, or clone `<DB>_FACTORY_<run>_PROD` on real Snowflake. Real
  Databricks: job `factory-<run>-waveN`, schedule paused; in an incremental run pause (don't delete) the prior run's
  job for the waves it supersedes.
- `python3 tools/reconcile.py --db <prod stand-in> --spec out/recon/recon_spec.json --baseline out/baseline --tables <all target tables> --wave N --out out/recon/waveN_e2e.json`.
  A failure after cutover isn't self-corrected: `stage=execute state=failed`.
- Freeze: `cp -r waves/waveN/{convert.py,sql,tasks.json} databricks/frozen/waveN/` (plus `recon_overrides.json`) and
  write `MANIFEST.json`: `{wave, frozen_at, files: {<path>: sha256}, sources: {<job>: sha256 of talend_project/process/<job>*.item}}`.
- Outputs: `out/runs/waveN_run.json`, `out/runs/waveN_monitor.log`, `out/recon/waveN_e2e.json`.
- Commit `[waveN][execute] cut over and frozen` (result, duration), push `execute/done`.

## 5. Prior-run detection (`repo` step)

A prior run exists if `main` has `databricks/frozen/wave*/MANIFEST.json`, a `factory/*/wave-*-frozen` tag or
`out/migration_report.md`. Then, against `main`:

- **New / changed / removed jobs**: compare each `talend_project/process/*.item` (and `schedules.csv`) with the
  manifests' `sources` hashes; manifests without `sources`: `git diff --name-status <wave-K-frozen tag> origin/main -- talend_project/`.
- **Unmigrated**: inventory SQL jobs in no frozen wave (a run that stopped partway).
- **Affected**: frozen jobs that read a table a new or changed job writes.
- Unmerged `factory/<prior run>/*` branches: list and ignore.

## 6. Run modes

- **incremental**: §1–§4 incremental rules apply; waves start at K+1 with only the listed jobs.
- **fresh**: today's behaviour; wave PRs replace `databricks/frozen/`.
- **stop**: nothing to do.

## 7. Skill updates (`skill-update` step)

Turns a run's lessons into a proposed edit of this file, reviewed by the user in one PR together with §8's code backport.

- Evidence: `out/skill_feedback/wave*.md` from this run's waves, the report's recurring signatures and
  base-converter candidates, and the skill-vs-step conflicts noted by the run.
- Propose a change only with evidence (link the wave, attempt and commit for each). Prefer adding playbook rows,
  clarifying steps and recording lessons over rewriting sections. Keep section numbers and headings stable
  (the workflow cites `§n`); new material goes in an existing section or a new section at the end.
- Never change in the edit (propose in the PR body instead, for the user to decide): tolerances, escalation and
  self-correction limits, the status protocol, the frozen-file and never-edit rules, the commit conventions.
- Converter and tool code fixes are not skill text; they are backported to the shared tools by §8, in the same PR.
- Add a changelog line below: next version, date, run ID, summary.

## 8. Code backport (`skill-update` step, same PR as §7)

Brings fixes made in wave converter copies, and escalated shared-file fixes, back into the shared tools so the next
run (fresh or incremental, any repo using these tools) starts from them.

- Sources: the last frozen `databricks/frozen/wave<last>/convert.py` vs `tools/convert.py` (`diff -u`), the
  `converter_changes.md` entries of this run (backport candidates, escalated shared-file fixes), and skill feedback.
- Port each fix into `tools/convert.py`, `databricks/src/run_snowflake_sql.py` or `tools/*.py`; link each to its
  `converter_changes.md` entry (wave, attempt, commit). Generalize a wave-specific fix only if the evidence supports it;
  otherwise leave it as a candidate in the PR body.
- Never edit `databricks/frozen/`, `waves/`, `out/baseline/` or `out/recon/recon_spec.json`.
- Regression check, written to `out/backport/regression.json` and summarized in the PR body:
  1. For each frozen wave k in order: `python3 tools/convert.py k --frozen databricks/frozen --wave-dir /tmp/regress/wave<k> --out /tmp/regress/wave<k>.json`.
  2. Compare `/tmp/regress/wave<k>/{tasks.json,sql/*}` with `databricks/frozen/wave<k>/` by sha256 (the `MANIFEST.json` `files`).
  3. `python3 tools/validate.py k --rebuild` (sim) for each wave.
- Differences don't block the PR: list each (wave, file, `diff -u` excerpt, the fix that causes it, whether it changes
  results) under **Regression differences — accept?** in the PR body. Merging the PR accepts them; frozen waves stay as
  they are, and the differences apply only to future conversions. A failing `validate.py` is listed the same way, marked
  as a failure.
- Tests or self-checks added for a fix go in `tools/` next to the code.

## Changelog

- v1 (2026-12-16): initial version, from the workflow's step Details; adds incremental runs, skill feedback and code backport.
