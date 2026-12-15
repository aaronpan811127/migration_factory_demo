"""Shared SQL helpers: comment stripping, statement splitting, lineage regexes, context refs."""
import re

CONTEXT_RE = re.compile(r"\$\{context\.([A-Za-z_][A-Za-z0-9_]*)\}")
PARAM_RE = re.compile(r"\{\{\s*([A-Za-z_][A-Za-z0-9_]*)\s*\}\}")
IDENT = r"([A-Za-z_][A-Za-z0-9_$]*(?:\.[A-Za-z_][A-Za-z0-9_$]*){0,2})"

WRITE_RES = [
    re.compile(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TRANSIENT\s+|TEMPORARY\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?" + IDENT, re.I),
    re.compile(r"\bINSERT\s+(?:OVERWRITE\s+)?INTO\s+" + IDENT, re.I),
    re.compile(r"\bMERGE\s+INTO\s+" + IDENT, re.I),
    re.compile(r"\bUPDATE\s+" + IDENT, re.I),
    re.compile(r"\bDELETE\s+FROM\s+" + IDENT, re.I),
]
READ_RE = re.compile(r"\b(?:FROM|JOIN|USING)\s+" + IDENT, re.I)
DELETE_FROM_RE = re.compile(r"\bDELETE\s+FROM\s+" + IDENT, re.I)
GRANT_RE = re.compile(r"^\s*(GRANT|REVOKE)\b", re.I)
CTE_RE = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)\s+AS\s*\(", re.I)


def strip_comments(sql):
    """Remove -- and /* */ comments, leaving string literals intact."""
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
    """Strip comments first, then split on ; outside string literals. Drops empty statements."""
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


def norm_table(name):
    return name.split(".")[-1].upper()


def lineage(sql):
    """Return (reads, writes) sets of table names for a SQL script."""
    reads, writes = set(), set()
    for stmt in split_statements(sql):
        if GRANT_RE.match(stmt):
            continue
        ctes = {m.group(1).upper() for m in CTE_RE.finditer(stmt)}
        deleted = {norm_table(m.group(1)) for m in DELETE_FROM_RE.finditer(stmt)}
        for rx in WRITE_RES:
            for m in rx.finditer(stmt):
                writes.add(norm_table(m.group(1)))
        for m in READ_RE.finditer(stmt):
            t = norm_table(m.group(1))
            if t not in ctes and t not in deleted:
                reads.add(t)
    return reads - writes, writes


def context_refs(sql):
    return sorted(set(CONTEXT_RE.findall(sql)))
