# Other eviction/admission policies, compared with LRU under the same segment logic.
# Pages after the first of the same segment in one request count as hits without touching policy
# state: the translation was already obtained for this request. For LRU this equals online_sim.
import itertools
import sys
from collections import OrderedDict
from concurrent.futures import ProcessPoolExecutor

from audit_common import load
from online_sim import LiveSegmentIndex, PAGE_SECTORS, GROUP_SIZE, insert_after

CAPS = {"proj_3": (498, 1533), "hm_0": (390, 610), "homes": (1684, 4542)}
LRU_HITS = {("proj_3", 498): 3667681, ("hm_0", 390): 884077, ("homes", 1684): 135316,
            ("proj_3", 1533): 3685337, ("hm_0", 610): 891745, ("homes", 4542): 136525}


class Base:
    def __init__(s, cap):
        s.cap = cap
    def set_len(s, k, l):
        pass


class LRU(Base):
    def __init__(s, cap):
        super().__init__(cap)
        s.c = OrderedDict()
    def size(s): return len(s.c)
    def __contains__(s, k): return k in s.c
    def _ev(s):
        if len(s.c) >= s.cap:
            s.c.popitem(last=False)
    def hit(s, k): s.c.move_to_end(k)
    def miss(s, k):
        s._ev()
        s.c[k] = True
    write = miss
    def remove(s, k): s.c.pop(k, None)
    def split(s, sib, k):
        if sib in s.c:
            s._ev()
            if sib in s.c:
                insert_after(s.c, sib, k)
            else:
                s.c[k] = True


class WriteQ(Base):
    """Write-created segments wait in a small FIFO; a read promotes them to the main LRU."""
    def __init__(s, cap, frac=.1):
        super().__init__(cap)
        s.q, s.m = OrderedDict(), OrderedDict()
        s.qcap = max(int(cap * frac), 1)
    def size(s): return len(s.q) + len(s.m)
    def __contains__(s, k): return k in s.q or k in s.m
    def _ev(s):
        if s.size() >= s.cap:
            if s.q and (len(s.q) >= s.qcap or not s.m):
                s.q.popitem(last=False)
            else:
                s.m.popitem(last=False)
    def hit(s, k):
        if k in s.q:
            del s.q[k]
            s.m[k] = True
        else:
            s.m.move_to_end(k)
    def miss(s, k):
        s._ev()
        s.m[k] = True
    def write(s, k):
        s._ev()
        s.q[k] = True
    def remove(s, k):
        s.q.pop(k, None)
        s.m.pop(k, None)
    def split(s, sib, k):
        for od in (s.q, s.m):
            if sib in od:
                s._ev()
                if sib in od:
                    insert_after(od, sib, k)
                else:
                    s.m[k] = True
                return


class S3FIFO(Base):
    def __init__(s, cap, threshold=1, frac=.1):
        super().__init__(cap)
        s.S, s.M, s.G, s.f = OrderedDict(), OrderedDict(), OrderedDict(), {}
        s.scap = max(int(cap * frac), 1)
        s.mcap = max(cap - s.scap, 1)
        s.t = threshold
    def size(s): return len(s.S) + len(s.M)
    def __contains__(s, k): return k in s.S or k in s.M
    def _ghost(s, k):
        s.G[k] = True
        if len(s.G) > s.mcap:
            s.G.popitem(last=False)
    def _ev(s):
        while s.size() >= s.cap:
            if s.S and (len(s.S) >= s.scap or not s.M):
                k, _ = s.S.popitem(last=False)
                if s.f.get(k, 0) >= s.t:
                    s.f[k] = 0
                    s.M[k] = True
                else:
                    s.f.pop(k, None)
                    s._ghost(k)
            else:
                k, _ = s.M.popitem(last=False)
                if s.f.get(k, 0) > 0:
                    s.f[k] -= 1
                    s.M[k] = True
                else:
                    s.f.pop(k, None)
    def hit(s, k): s.f[k] = min(s.f.get(k, 0) + 1, 3)
    def _ins(s, k):
        s._ev()
        s.f[k] = 0
        if k in s.G:
            del s.G[k]
            s.M[k] = True
        else:
            s.S[k] = True
    miss = write = _ins
    def remove(s, k):
        s.S.pop(k, None)
        s.M.pop(k, None)
        s.G.pop(k, None)
        s.f.pop(k, None)
    def split(s, sib, k):
        for od in (s.S, s.M):
            if sib in od:
                fr = s.f.get(sib, 0)
                s._ev()
                if sib in od:
                    insert_after(od, sib, k)
                else:
                    s.S[k] = True
                s.f[k] = fr
                return


class ARC(Base):
    def __init__(s, cap):
        super().__init__(cap)
        s.T1, s.T2, s.B1, s.B2 = OrderedDict(), OrderedDict(), OrderedDict(), OrderedDict()
        s.p = 0.0
    def size(s): return len(s.T1) + len(s.T2)
    def __contains__(s, k): return k in s.T1 or k in s.T2
    def _rep(s, in_b2=False):
        if s.size() < s.cap:
            return
        if s.T1 and (not s.T2 or len(s.T1) > s.p or (in_b2 and len(s.T1) == s.p)):
            k, _ = s.T1.popitem(last=False)
            s.B1[k] = True
        else:
            k, _ = s.T2.popitem(last=False)
            s.B2[k] = True
    def hit(s, k):
        if k in s.T1:
            del s.T1[k]
        else:
            del s.T2[k]
        s.T2[k] = True
    def miss(s, k):
        c = s.cap
        if k in s.B1:
            s.p = min(c, s.p + max(len(s.B2) / max(len(s.B1), 1), 1))
            s._rep()
            del s.B1[k]
            s.T2[k] = True
        elif k in s.B2:
            s.p = max(0, s.p - max(len(s.B1) / max(len(s.B2), 1), 1))
            s._rep(True)
            s.B2.pop(k, None)
            s.T2[k] = True
        else:
            l1 = len(s.T1) + len(s.B1)
            tot = l1 + len(s.T2) + len(s.B2)
            if l1 >= c:
                if len(s.T1) < c:
                    if s.B1:
                        s.B1.popitem(last=False)
                    s._rep()
                else:
                    s.T1.popitem(last=False)
            elif tot >= c:
                if tot >= 2 * c and s.B2:
                    s.B2.popitem(last=False)
                s._rep()
            s.T1[k] = True
    write = miss
    def remove(s, k):
        for od in (s.T1, s.T2, s.B1, s.B2):
            od.pop(k, None)
    def split(s, sib, k):
        for od in (s.T1, s.T2):
            if sib in od:
                s._rep()
                if sib in od:
                    insert_after(od, sib, k)
                else:
                    s.T1[k] = True
                return


class WTinyLFU(Base):
    """Window LRU (1%) + main SLRU (20/80) with frequency-based admission. Counts are an exact
    table with periodic halving, an idealized stand-in for the usual sketch."""
    def __init__(s, cap):
        super().__init__(cap)
        s.wcap = max(int(cap * .01), 1)
        s.mcap = max(cap - s.wcap, 1)
        s.pcap = max(int(s.mcap * .8), 1)
        s.W, s.prob, s.pro, s.n, s.ops = OrderedDict(), OrderedDict(), OrderedDict(), {}, 0
    def size(s): return len(s.W) + len(s.prob) + len(s.pro)
    def __contains__(s, k): return k in s.W or k in s.prob or k in s.pro
    def _count(s, k):
        s.n[k] = s.n.get(k, 0) + 1
        s.ops += 1
        if s.ops >= 10 * s.cap:
            s.ops = 0
            s.n = {a: b // 2 for a, b in s.n.items() if b > 1}
    def _flush_window(s):
        while len(s.W) > s.wcap:
            k, _ = s.W.popitem(last=False)
            if len(s.prob) + len(s.pro) < s.mcap:
                s.prob[k] = True
                continue
            pool = s.prob if s.prob else s.pro
            v = next(iter(pool))
            if s.n.get(k, 0) > s.n.get(v, 0):
                del pool[v]
                s.prob[k] = True
    def hit(s, k):
        s._count(k)
        if k in s.W:
            s.W.move_to_end(k)
        elif k in s.prob:
            del s.prob[k]
            s.pro[k] = True
            if len(s.pro) > s.pcap:
                a, _ = s.pro.popitem(last=False)
                s.prob[a] = True
        else:
            s.pro.move_to_end(k)
    def miss(s, k):
        s._count(k)
        s.W[k] = True
        s._flush_window()
    def write(s, k):
        s.W[k] = True
        s._flush_window()
    def remove(s, k):
        for od in (s.W, s.prob, s.pro):
            od.pop(k, None)
        s.n.pop(k, None)
    def split(s, sib, k):
        for od in (s.W, s.prob, s.pro):
            if sib in od:
                s.n[k] = s.n.get(sib, 0)
                insert_after(od, sib, k)
                if s.size() > s.cap:
                    pool = s.prob or s.pro or s.W
                    pool.popitem(last=False)
                return


class LearnedLenFreq(Base):
    """Learns P(re-read) per freq x length bucket online and evicts the lowest bucket among the
    oldest `window` LRU entries. Oldest wins ties."""
    FE = (0, 1, 2, 4, 16)
    LE = (0, 1, 4, 16, 64)

    def __init__(s, cap, window=64):
        super().__init__(cap)
        s.c, s.F, s.L, s.H, s.D, s.w, s.ops = OrderedDict(), {}, {}, {}, {}, window, 0
    def size(s): return len(s.c)
    def __contains__(s, k): return k in s.c
    def set_len(s, k, l): s.L[k] = l
    def _b(s, k):
        f, l = s.F.get(k, 0), s.L.get(k, 0)
        return (sum(f >= e for e in s.FE), sum(l >= e for e in s.LE))
    def _score(s, k):
        b = s._b(k)
        h, d = s.H.get(b, 0), s.D.get(b, 0)
        return (h + 1) / (h + d + 2)
    def _tick(s):
        s.ops += 1
        if s.ops >= 10 * s.cap:
            s.ops = 0
            s.H = {a: b / 2 for a, b in s.H.items()}
            s.D = {a: b / 2 for a, b in s.D.items()}
    def _ev(s):
        if len(s.c) >= s.cap:
            v = min(itertools.islice(s.c, s.w), key=s._score)
            b = s._b(v)
            s.D[b] = s.D.get(b, 0) + 1
            del s.c[v]
    def _seen(s, k):
        b = s._b(k)
        s.H[b] = s.H.get(b, 0) + 1
        s.F[k] = s.F.get(k, 0) + 1
        s._tick()
    def hit(s, k):
        s._seen(k)
        s.c.move_to_end(k)
    def miss(s, k):
        s._seen(k)
        s._ev()
        s.c[k] = True
    def write(s, k):
        s.F[k] = 0
        s._ev()
        s.c[k] = True
    def remove(s, k):
        if k in s.c:
            b = s._b(k)
            s.D[b] = s.D.get(b, 0) + 1
            del s.c[k]
        s.F.pop(k, None)
        s.L.pop(k, None)
    def split(s, sib, k):
        if sib in s.c:
            s.F[k] = s.F.get(sib, 0)
            s._ev()
            if sib in s.c:
                insert_after(s.c, sib, k)
            else:
                s.c[k] = True


POL = {"LRU": LRU, "WriteQ-LRU": WriteQ, "S3-FIFO(t=1)": lambda c: S3FIFO(c, 1), "S3-FIFO(t=2)": lambda c: S3FIFO(c, 2),
       "ARC": ARC, "W-TinyLFU": WTinyLFU, "LearnedLenFreq": LearnedLenFreq}


def run(ev, name, cap):
    c = POL[name](cap)
    live, buf = LiveSegmentIndex(), []
    hits = total = first = first_hit = 0
    max_size = 0

    def reg(a, l):
        k, removed, trimmed = live.insert(a, l)
        for r in removed:
            c.remove(r)
        c.set_len(k, l)
        sib = None
        for sid, ln, is_new in trimmed:
            c.set_len(sid, ln)
            if is_new:
                if sib is not None:
                    c.split(sib, sid)
            else:
                sib = sid
        c.write(k)

    def fl():
        if not buf:
            return
        ch = sorted(set(buf))
        buf.clear()
        s, l = ch[0], 0
        for p, q in zip(ch, ch[1:]):
            if q == p + 1:
                l += 1
            else:
                reg(s, l)
                s, l = q, 0
        reg(s, l)

    for ts, lba, size, op in ev:
        sp, ep = lba // PAGE_SECTORS, (lba + max(size, 1) - 1) // PAGE_SECTORS
        if op == "W":
            buf.extend(range(sp, ep + 1))
            if len(buf) >= GROUP_SIZE:
                fl()
                max_size = max(max_size, c.size())
        else:
            prev = None
            for p in range(sp, ep + 1):
                k = live.find(p)
                if k is None:
                    continue
                total += 1
                if k == prev:
                    hits += 1
                    continue
                prev = k
                first += 1
                if k in c:
                    hits += 1
                    first_hit += 1
                    c.hit(k)
                else:
                    c.miss(k)
                    max_size = max(max_size, c.size())
    fl()
    return hits, total, first, first_hit, max(max_size, c.size())


def job(a):
    t, cap, p = a
    return (t, cap, p, *run(load(t), p, cap))


if __name__ == "__main__":
    traces, workers = sys.argv[1].split(","), int(sys.argv[2])
    jobs = [(t, c, p) for t in traces for c in CAPS[t] for p in POL]
    with ProcessPoolExecutor(workers) as ex:
        for t, c, p, h, tot, f, fh, ms in ex.map(job, jobs):
            chk = ""
            if p == "LRU":
                chk = " check=" + ("OK" if h == LRU_HITS[(t, c)] else f"MISMATCH expected {LRU_HITS[(t, c)]}")
            over = " OVER_CAPACITY" if ms > c else ""
            print(f"{t}\tcap={c}\t{p}\thits={h}\ttotal={tot}\tratio={h/tot:.4f}\tfirst_ratio={fh/f:.4f}\tmax_size={ms}{chk}{over}", flush=True)
