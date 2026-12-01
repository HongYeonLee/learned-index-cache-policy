# Professor meeting items 1-3.
# For each (trace, capacity) runs LRU, LFU-DA, Oracle(Belady) with audit_sim's "base" flow and records
#   - hit ratio (page level, same as online_sim) and first-touch ratio
#   - length (pages) of every evicted segment, at the moment it is evicted
#   - length of segments resident in the cache, sampled every SAMPLE-th eviction
# Removals by overwrite are not evictions and are not counted.
import heapq
import sys
from concurrent.futures import ProcessPoolExecutor

import audit_sim as A
from audit_common import load
from online_sim import LiveSegmentIndex, PAGE_SECTORS

BK = (1, 2, 4, 16, 64, 256)           # page-count bucket lower edges
LAB = ["1", "2-3", "4-15", "16-63", "64-255", "256+"]
SAMPLE = 200


def bucket(n):
    i = 0
    for e in BK[1:]:
        if n >= e:
            i += 1
    return i


class Log:
    def init_log(s, ln):
        s.ln, s.ev_h, s.res_h, s.n_ev = ln, [0] * len(BK), [0] * len(BK), 0
    def log(s, k):
        s.ev_h[bucket(s.ln.get(k, 0) + 1)] += 1
        s.n_ev += 1
        if s.n_ev % SAMPLE == 0:
            for x in s.keys():
                s.res_h[bucket(s.ln.get(x, 0) + 1)] += 1


class LRU(Log, A.LRU):
    def keys(s): return s.c
    def on_insert(s, k, req, from_write=False, length=0):
        if len(s.c) >= s.cap:
            s.log(next(iter(s.c)))
        super().on_insert(k, req, from_write, length)
    def split(s, sib, k):
        if sib in s.c and len(s.c) >= s.cap:
            s.log(next(iter(s.c)))
        super().split(sib, k)


class LFU(Log, A.LFU):
    def keys(s): return s.c
    def _ev(s):
        if len(s.c) >= s.cap:
            while s.h:
                v, _, k = heapq.heappop(s.h)
                if k in s.c and s.pr.get(k) == v:
                    s.log(k)
                    s.L = v
                    s.c.discard(k)
                    s.pr.pop(k, None)
                    break


class Oracle(Log, A.Belady):
    def keys(s): return s.c
    def _ev(s):
        if len(s.c) >= s.cap:
            while s.h:
                n, k = heapq.heappop(s.h)
                if k in s.c and s.pr.get(k) == -n:
                    s.log(k)
                    s.c.discard(k)
                    s.pr.pop(k, None)
                    break


def run(ev, policy, cap, fut=None):
    ln = {}
    c = {"LRU": lambda: LRU(cap), "LFU": lambda: LFU(cap), "Oracle": lambda: Oracle(cap, fut)}[policy]()
    c.init_log(ln)
    is_or, is_lfu = policy == "Oracle", policy == "LFU"
    live, buf = LiveSegmentIndex(), []
    hits = total = first = first_hit = 0
    cur = 0

    def reg(a, l):
        k, removed, trimmed = live.insert(a, l)
        for r in removed:
            c.remove(r)
            ln.pop(r, None)
        ln[k] = l
        sib = None
        for sid, l2, is_new in trimmed:
            ln[sid] = l2
            if is_new:
                if sib is not None:
                    c.split(sib, sid, cur) if is_or else c.split(sib, sid)
            else:
                sib = sid
        if k in c:
            c.on_hit(k, cur)
        else:
            c.on_insert(k, cur, from_write=True)

    def fl():
        if not buf:
            return
        ch = sorted(set(buf))
        buf.clear()
        for a, l in A.iter_segments(ch, False):
            reg(a, l)

    for idx, (ts, lba, size, op) in enumerate(ev):
        cur = idx
        sp, ep = lba // PAGE_SECTORS, (lba + max(size, 1) - 1) // PAGE_SECTORS
        if op == "W":
            buf.extend(range(sp, ep + 1))
            if len(buf) >= 256:
                fl()
        else:
            seen = None
            for p in range(sp, ep + 1):
                k = live.find(p)
                if k is None:
                    continue
                total += 1
                rep = seen == k
                if not rep:
                    first += 1
                    seen = k
                hit = k in c
                if hit:
                    hits += 1
                    first_hit += not rep
                if is_lfu:
                    c.count(k)
                if hit:
                    c.on_hit(k, idx)
                else:
                    c.on_insert(k, idx)
    fl()
    return dict(hits=hits, total=total, first=first, first_hit=first_hit, n_ev=c.n_ev, ev_h=c.ev_h, res_h=c.res_h)


def job(a):
    t, cap = a
    ev = load(t)
    rpages = sum((lba + max(size, 1) - 1) // PAGE_SECTORS - lba // PAGE_SECTORS + 1 for _, lba, size, op in ev if op == "R")
    out = {}
    for p in ("LRU", "LFU", "Oracle"):
        fut = A.future_table(ev, 256, False, False) if p == "Oracle" else None
        out[p] = run(ev, p, cap, fut)
        del fut
    return t, cap, rpages, out


def fmt_h(h):
    s = sum(h)
    return " ".join(f"{LAB[i]}:{h[i]/s*100:.1f}%" for i in range(len(h))) if s else "-"


if __name__ == "__main__":
    # argv: trace=cap0.1%,... levels workers
    spec = [x.split("=") for x in sys.argv[1].split(",")]
    levels, workers = int(sys.argv[2]), int(sys.argv[3])
    jobs = [(t, max(int(c) >> k, 1)) for k in range(levels) for t, c in spec]
    with ProcessPoolExecutor(workers) as ex:
        for t, cap, rp, out in ex.map(job, jobs):
            for p, r in out.items():
                print(f"{t}\tcap={cap}\t{p}\tratio={r['hits']/max(r['total'],1):.4f}\tfirst_ratio={r['first_hit']/max(r['first'],1):.4f}"
                      f"\tcovered_read_pages={r['total']/max(rp,1)*100:.1f}%\tevictions={r['n_ev']}"
                      f"\tEVICTED[{fmt_h(r['ev_h'])}]\tRESIDENT[{fmt_h(r['res_h'])}]", flush=True)
