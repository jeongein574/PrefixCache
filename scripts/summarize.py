# per-mode stats from bin/compare.txt
# usage: python3 scripts/summarize.py [bin/compare.txt]
import json, sys

def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(p * len(xs)))]

path = sys.argv[1] if len(sys.argv) > 1 else "bin/compare.txt"
modes, cur = {}, None
for line in open(path):
    line = line.strip()
    if line.startswith("==="):
        cur = line.strip("= ")
        modes[cur] = []
    elif line.startswith("{") and cur:
        r = json.loads(line)
        if not r.get("summary"):
            modes[cur].append(r)

print(f"{'mode':32} {'n':>4} {'p50':>6} {'p99':>6} {'mem%':>6} {'store%':>7} {'recomp':>7}")
for mode, rs in modes.items():
    if not rs:
        continue
    ttft = [r["ttft_ms"] for r in rs]
    mem = sum(r["memory"] for r in rs)
    store = sum(r["store"] for r in rs)
    recomp = sum(r["recomputed"] for r in rs)
    total = mem + store + recomp
    print(f"{mode:32} {len(rs):>4} {pct(ttft, .5):>6} {pct(ttft, .99):>6} "
          f"{100 * mem / total:>5.0f}% {100 * store / total:>6.0f}% {recomp:>7}")