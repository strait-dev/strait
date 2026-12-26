#!/usr/bin/env python3
"""Count the transactions of a Postgres statement log by what ran in them.

The log is the one `SYSBENCH_PG_LOG_DIR` makes the sysbench harness write
(log_statement=all, log_line_prefix='%m|%p|%v|'). A transaction is one
backend and virtual transaction id; its source is the first statements that
say what it is for, once the session plumbing (begin, set_config, savepoints,
pings) is skipped. Output is one row per source: transactions per second,
statements per transaction, and the share of all transactions.

    txsources.py WINDOW_SECS LOGFILE [TOP]
"""
import collections
import re
import sys

LINE = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d+) UTC\|(\d+)\|([^|]*)\|LOG:  (?:statement|execute [^:]*): ?(.*)$")
SKIP = re.compile(
    r"^(begin|commit|rollback|savepoint|release savepoint|select set_config|set local|set |-- ping|select \$1$|reset|listen|unlisten|discard|deallocate|select pg_notify|$)",
    re.I,
)


def norm(text: str) -> str:
    text = re.sub(r"\s+", " ", text).strip()
    text = re.sub(r"\$\d+", "$", text)
    return text


def main() -> None:
    window = float(sys.argv[1])
    path = sys.argv[2]
    top = int(sys.argv[3]) if len(sys.argv) > 3 else 40
    txs: dict[tuple[str, str], list[str]] = collections.OrderedDict()
    current = None
    with open(path, errors="replace") as fh:
        for raw in fh:
            raw = raw.rstrip("\n")
            m = LINE.match(raw)
            if m:
                _, pid, vxid, sql = m.groups()
                if vxid in ("", "/0") or "/" not in vxid:
                    current = None
                    continue
                current = (pid, vxid)
                txs.setdefault(current, []).append(sql)
            elif current is not None and raw.startswith("\t"):
                txs[current][-1] += " " + raw.strip()
    sources = collections.Counter()
    stmts = collections.Counter()
    for (_, _), lines in txs.items():
        parts = []
        for sql in lines:
            n = norm(sql)
            if SKIP.match(n):
                if n.lower().startswith("select pg_notify") or "pg_notify(" in n:
                    parts.append("NOTIFY")
                continue
            if "pg_notify(" in n:
                parts.append("NOTIFY")
                continue
            parts.append(n[:70])
            if len(parts) == 2:
                break
        if not parts:
            parts = ["(plumbing only)"]
        key = " | ".join(parts)
        sources[key] += 1
        stmts[key] += len(lines)
    total = sum(sources.values())
    print(f"transactions {total}  per second {total / window:.1f}  window {window:.0f}s")
    print(f"{'tx/s':>8} {'stmts/tx':>9} {'share':>6}  source")
    for key, n in sources.most_common(top):
        print(f"{n / window:8.1f} {stmts[key] / n:9.1f} {100 * n / total:5.1f}%  {key}")


if __name__ == "__main__":
    main()
