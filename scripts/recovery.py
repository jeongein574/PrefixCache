# ttft and hit rates in 2 second windows from bin/recovery.txt
import json, sys

path = sys.argv[1] if len(sys.argv) > 1 else "bin/recovery.txt"
kill_b = float(sys.argv[2]) if len(sys.argv) > 2 else 8
kill_s = float(sys.argv[3]) if len(sys.argv) > 3 else 16
win = 2.0

def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(p * len(xs)))] if xs else 0

rows = {}
for line in open(path):
    line = line.strip()
    if not line.startswith("{"):
        continue
    r = json.loads(line)
    if r.get("summary"):
        continue
    w = int(r["t_ms"] / 1000 / win)
    rows.setdefault(w, []).append(r)

print(f"{'window':>9} {'n':>4} {'p50':>5} {'p99':>5} {'mem%':>5} {'store%':>6} {'recomp':>6} {'errors':>6}")
for w in sorted(rows):
    rs = rows[w]
    ok = [r for r in rs if "error" not in r]
    errs = len(rs) - len(ok)
    ttft = [r["ttft_ms"] for r in ok]
    mem = sum(r["memory"] for r in ok)
    store = sum(r["store"] for r in ok)
    recomp = sum(r["recomputed"] for r in ok)
    total = max(1, mem + store + recomp)
    lo, hi = w * win, (w + 1) * win
    note = ""
    if lo <= kill_b < hi:
        note += "  <- b1 killed"
    if lo <= kill_s < hi:
        note += "  <- s1 killed"
    print(f"{lo:4.0f}-{hi:<3.0f}s {len(rs):>4} {pct(ttft, .5):>5} {pct(ttft, .99):>5} "
          f"{100 * mem / total:>4.0f}% {100 * store / total:>5.0f}% {recomp:>6} {errs:>6}{note}")