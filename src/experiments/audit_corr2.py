# Corrected correlation measurement.
# Differences from analyze_reuse_predictors.py:
#  - length/freq frozen at the eviction moment (no future information)
#  - split right-piece handling identical to build_and_run, so the LRU run equals the main result
#  - freq = reads of this segment so far, kept across evictions, counted once per request
#    (raw per-page freq also recorded), independent of whether LRU happened to cache it
#  - reports pooled and within-snapshot results, reused-only results and AUC
import bisect
import random
import sys
from collections import OrderedDict

from audit_common import load
from online_sim import LiveSegmentIndex, PAGE_SECTORS, GROUP_SIZE, insert_after
from analyze_reuse_predictors import spearman

name, cap, label = sys.argv[1], int(sys.argv[2]), sys.argv[3]
ev = load(name)
N = len(ev)
rng = random.Random(42)
NS, SC = 500, 200


def segs(chunk):
    s, l = chunk[0], 0
    for p, c in zip(chunk, chunk[1:]):
        if c == p + 1:
            l += 1
        else:
            yield s, l
            s, l = c, 0
    yield s, l


live1, buf, fut = LiveSegmentIndex(), [], {}
for idx, (ts, lba, size, op) in enumerate(ev):
    sp, ep = lba // PAGE_SECTORS, (lba + max(size, 1) - 1) // PAGE_SECTORS
    if op == "W":
        buf.extend(range(sp, ep + 1))
        if len(buf) >= GROUP_SIZE:
            ch = sorted(set(buf))
            buf.clear()
            for a, l in segs(ch):
                live1.insert(a, l)
    else:
        for p in range(sp, ep + 1):
            k = live1.find(p)
            if k is not None:
                fut.setdefault(k, []).append(idx)
if buf:
    for a, l in segs(sorted(set(buf))):
        live1.insert(a, l)


def nxt(k, idx):
    v = fut.get(k)
    if not v:
        return None
    i = bisect.bisect_right(v, idx)
    return v[i] if i < len(v) else None


live, cache, LEN, FREQ, FPG, b2 = LiveSegmentIndex(), OrderedDict(), {}, {}, {}, []
res, ec, hits, total = [], 0, 0, 0


def snap(idx):
    keys = list(cache.keys())
    n = len(keys)
    ids = set(range(n)) if n <= SC else set(rng.sample(range(n), SC))
    ids.add(0)
    return idx, [(keys[i], n - 1 - i, LEN.get(keys[i], 0), FREQ.get(keys[i], 0), FPG.get(keys[i], 0)) for i in sorted(ids)]


def evict(idx):
    global ec
    if len(cache) >= cap:
        ec += 1
        if len(res) < NS:
            res.append(snap(idx))
        else:
            j = rng.randint(0, ec - 1)
            if j < NS:
                res[j] = snap(idx)
        cache.popitem(last=False)


def reg(a, l, idx):
    k, removed, trimmed = live.insert(a, l)
    for r in removed:
        cache.pop(r, None)
        LEN.pop(r, None)
        FREQ.pop(r, None)
        FPG.pop(r, None)
    LEN[k], FREQ[k], FPG[k] = l, 0, 0
    sib = None
    for sid, ln, is_new in trimmed:
        LEN[sid] = ln
        if is_new:
            FREQ[sid], FPG[sid] = FREQ.get(sib, 0), FPG.get(sib, 0)
            if sib is not None and sib in cache:
                evict(idx)
                if sib in cache:
                    insert_after(cache, sib, sid)
                else:
                    cache[sid] = True
        else:
            sib = sid
    evict(idx)
    cache[k] = True


for idx, (ts, lba, size, op) in enumerate(ev):
    sp, ep = lba // PAGE_SECTORS, (lba + max(size, 1) - 1) // PAGE_SECTORS
    if op == "W":
        b2.extend(range(sp, ep + 1))
        if len(b2) >= GROUP_SIZE:
            ch = sorted(set(b2))
            b2.clear()
            for a, l in segs(ch):
                reg(a, l, idx)
    else:
        prev = None
        for p in range(sp, ep + 1):
            k = live.find(p)
            if k is None:
                continue
            total += 1
            FPG[k] = FPG.get(k, 0) + 1
            if k != prev:
                FREQ[k] = FREQ.get(k, 0) + 1
                prev = k
            if k in cache:
                hits += 1
                cache.move_to_end(k)
            else:
                evict(idx)
                cache[k] = True
if b2:
    for a, l in segs(sorted(set(b2))):
        reg(a, l, N)

rows = []
for si, (idx, items) in enumerate(res):
    for k, age, ln, f, fp in items:
        n = nxt(k, idx)
        rows.append((si, age, ln, f, fp, (n - idx) if n is not None else N, n is not None))


def col(i, rs=rows):
    return [r[i] for r in rs]


def auc(sc, lab):
    ps = sorted(zip(sc, lab))
    n, pos = len(ps), sum(lab)
    if not pos or pos == n:
        return None
    i, rs = 0, 0.0
    while i < n:
        j = i
        while j + 1 < n and ps[j + 1][0] == ps[i][0]:
            j += 1
        ar = (i + j) / 2 + 1
        rs += ar * sum(ps[t][1] for t in range(i, j + 1))
        i = j + 1
    return (rs - pos * (pos + 1) / 2) / (pos * (n - pos))


AGE, LN, F, FP, D, R = 1, 2, 3, 4, 5, 6
reused = [r for r in rows if r[R]]
y = [int(r[R]) for r in rows]
print(f"[{name} {label}] cap={cap} LRU hits={hits} total={total} ratio={hits/total:.4f} evictions={ec} rows={len(rows)} never_reused={100-100*len(reused)/len(rows):.1f}%")
print(f"  ALL    age~dist={spearman(col(AGE),col(D)):+.3f} freq~dist={spearman(col(F),col(D)):+.3f} pagefreq~dist={spearman(col(FP),col(D)):+.3f} length~dist={spearman(col(LN),col(D)):+.3f} length~freq={spearman(col(LN),col(F)):+.3f} length~pagefreq={spearman(col(LN),col(FP)):+.3f}")
rd = col(D, reused)
print(f"  REUSED age~dist={spearman(col(AGE,reused),rd):+.3f} freq~dist={spearman(col(F,reused),rd):+.3f} length~dist={spearman(col(LN,reused),rd):+.3f} length~freq={spearman(col(LN,reused),col(F,reused)):+.3f}")
ws = {"young": [], "freq": [], "length": []}
for si in range(len(res)):
    rs = [r for r in rows if r[0] == si]
    lb = [int(r[R]) for r in rs]
    for nm, sc in (("young", [-r[AGE] for r in rs]), ("freq", col(F, rs)), ("length", col(LN, rs))):
        v = auc(sc, lb)
        if v is not None:
            ws[nm].append(v)
print("  AUC(will be re-read) pooled young=%.3f freq=%.3f length=%.3f | within-snapshot young=%.3f freq=%.3f length=%.3f (0.5=no signal)" % (
    auc([-a for a in col(AGE)], y), auc(col(F), y), auc(col(LN), y),
    *(sum(ws[k]) / max(len(ws[k]), 1) for k in ("young", "freq", "length"))))
parts = []
for a, b in ((0, 1), (1, 4), (4, 16), (16, 64), (64, 10**9)):
    rs = [r for r in rows if a <= r[LN] < b]
    if rs:
        parts.append(f"L[{a},{b if b<10**9 else 'inf'}) n={len(rs)} P={100*sum(r[R] for r in rs)/len(rs):.1f}%")
print("  P(re-read) by length: " + " | ".join(parts))
parts = []
for a, b in ((0, 1), (1, 2), (2, 4), (4, 16), (16, 10**9)):
    rs = [r for r in rows if a <= r[F] < b]
    if rs:
        parts.append(f"F[{a},{b if b<10**9 else 'inf'}) n={len(rs)} P={100*sum(r[R] for r in rs)/len(rs):.1f}%")
print("  P(re-read) by freq:   " + " | ".join(parts), flush=True)
