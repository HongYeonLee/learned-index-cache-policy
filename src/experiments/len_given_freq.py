# Does length add information once freq is known?
# Compares candidates only within the same eviction snapshot AND the same value of the controlled
# variable. AUC = P(re-read candidate has larger score than a never-re-read one), ties = 0.5.
import io
import os
import runpy
import subprocess
import sys
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout

HERE = os.path.dirname(os.path.abspath(__file__))
CAPS = {"proj_3": (498, 1533), "hm_0": (390, 610), "homes": (1684, 4542)}


def pairs(score_label):
    """score_label: list of (score, label). Returns concordant weight and pair count."""
    by = defaultdict(lambda: [0, 0])
    for s, y in score_label:
        by[s][y] += 1
    neg_below = 0
    conc = 0.0
    total_pos = total_neg = 0
    for s in sorted(by):
        n0, n1 = by[s]
        conc += n1 * (neg_below + n0 / 2)
        neg_below += n0
        total_pos += n1
        total_neg += n0
    return conc, total_pos * total_neg


def conditional_auc(rows, score, control):
    """Mean of per-snapshot AUC within control groups, with a 95% interval across snapshots."""
    per_snap = defaultdict(lambda: defaultdict(list))
    for r in rows:
        per_snap[r["snap"]][control(r)].append((score(r), int(r["y"])))
    vals = []
    for snap, groups in per_snap.items():
        c = p = 0.0
        for g in groups.values():
            a, b = pairs(g)
            c += a
            p += b
        if p:
            vals.append(c / p)
    n = len(vals)
    if not n:
        return float("nan"), 0.0, 0
    m = sum(vals) / n
    sd = (sum((v - m) ** 2 for v in vals) / max(n - 1, 1)) ** .5
    return m, 1.96 * sd / n ** .5, n


def bucket(v, edges):
    for a, b in zip(edges, edges[1:]):
        if a <= v < b:
            return a
    return edges[-2]


def analyze(name, cap, label):
    sys.argv = ["audit_corr2.py", name, str(cap), label]
    buf = io.StringIO()
    with redirect_stdout(buf):
        g = runpy.run_path(os.path.join(HERE, "audit_corr2.py"), run_name="__main__")
    rows = [dict(snap=r[0], age=r[1], L=r[2], f=r[3], y=r[6]) for r in g["rows"]]
    print(f"[{name} {label}] cap={cap} rows={len(rows)} reused={100*sum(r['y'] for r in rows)/len(rows):.1f}%  LRU ratio={g['hits']/g['total']:.4f}")
    none = lambda r: 0
    for lab, score, control in (
        ("length (통제 없음)", lambda r: r["L"], none),
        ("length | 같은 freq", lambda r: r["L"], lambda r: r["f"]),
        ("freq (통제 없음)", lambda r: r["f"], none),
        ("freq | 같은 length", lambda r: r["f"], lambda r: r["L"]),
        ("최근성 (통제 없음)", lambda r: -r["age"], none),
        ("최근성 | 같은 freq", lambda r: -r["age"], lambda r: r["f"]),
    ):
        m, ci, n = conditional_auc(rows, score, control)
        print(f"  {lab}: AUC={m:.3f} ±{ci:.3f} (snapshots={n})")
    fe, le = (0, 1, 2, 4, 16, 10**12), (0, 1, 4, 16, 64, 10**12)
    tab = defaultdict(lambda: [0, 0])
    for r in rows:
        k = (bucket(r["f"], fe), bucket(r["L"], le))
        tab[k][0] += 1
        tab[k][1] += r["y"]
    print("  P(재사용,%) [n] by freq(행) x length(열: L=0, 1-3, 4-15, 16-63, 64+)")
    for f in fe[:-1]:
        cells = []
        for l in le[:-1]:
            n, y = tab[(f, l)]
            cells.append(f"{100*y/n:5.1f}[{n}]" if n >= 50 else f"  -  [{n}]")
        print(f"   f>={f:<3d} " + "  ".join(cells))
    sys.stdout.flush()


if __name__ == "__main__":
    if len(sys.argv) == 4:
        analyze(sys.argv[1], int(sys.argv[2]), sys.argv[3])
    else:
        env = dict(os.environ, PYTHONIOENCODING="utf-8", PYTHONDONTWRITEBYTECODE="1")

        def go(a):
            r = subprocess.run([sys.executable, __file__, *map(str, a)], cwd=HERE, env=env, capture_output=True, text=True, encoding="utf-8")
            return r.stdout + (f"ERROR {a}: {r.stderr[-1500:]}\n" if r.returncode else "")

        jobs = [(t, c, lb) for t in CAPS for c, lb in zip(CAPS[t], ("existing_cap", "true_0.1pct"))]
        with ThreadPoolExecutor(6) as ex:
            for out in ex.map(go, jobs):
                print(out, flush=True)
