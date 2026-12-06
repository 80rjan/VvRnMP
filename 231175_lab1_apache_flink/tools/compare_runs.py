"""Compares the outputs of two runs (files written by dump_topic.py).

    uv run tools/compare_runs.py runs/candles-latest.jsonl runs/candles-earliest.jsonl

The field emittedAt (wall-clock time of emission) is ignored for equality and used to report how
long each run took to produce its results (first -> last emitted message).
"""
import json
import sys
from collections import Counter
from datetime import datetime, timezone


def load(path):
    with open(path) as f:
        return [json.loads(line) for line in f if line.strip()]


def strip(rec):
    return json.dumps({k: v for k, v in rec.items() if k != "emittedAt"}, sort_keys=True)


def span(recs):
    ts = [r["emittedAt"] for r in recs if "emittedAt" in r]
    if not ts:
        return "n/a"
    first, last = min(ts), max(ts)
    fmt = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%H:%M:%S")
    return f"{(last - first) / 1000:.1f}s (first {fmt(first)}, last {fmt(last)} UTC)"


def last_event(recs):
    keys = ("windowEnd", "eventTime", "ts")
    vals = [next((r[k] for k in keys if k in r), None) for r in recs]
    vals = [v for v in vals if v is not None]
    return datetime.fromtimestamp(max(vals) / 1000, timezone.utc).isoformat() if vals else "n/a"


def main():
    a_path, b_path = sys.argv[1], sys.argv[2]
    a, b = load(a_path), load(b_path)
    ca, cb = Counter(map(strip, a)), Counter(map(strip, b))
    only_a, only_b = ca - cb, cb - ca
    print(f"{a_path}: {len(a)} records, emitted over {span(a)}, last event time {last_event(a)}")
    print(f"{b_path}: {len(b)} records, emitted over {span(b)}, last event time {last_event(b)}")
    if "type" in (a or b or [{}])[0]:
        print("  types A:", dict(Counter(r["type"] for r in a)))
        print("  types B:", dict(Counter(r["type"] for r in b)))
    print(f"identical records: {sum((ca & cb).values())}, only in A: {sum(only_a.values())}, "
          f"only in B: {sum(only_b.values())}")
    for label, diff in (("A", only_a), ("B", only_b)):
        for rec in list(diff)[:5]:
            print(f"  only in {label}: {rec}")
    sys.exit(0 if not only_a and not only_b else 1)


if __name__ == "__main__":
    main()
