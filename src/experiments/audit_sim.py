# Unified audit simulator. Reuses the project's LiveSegmentIndex and reproduces online_sim's flow,
# with switches for each suspected issue, so one change is measured at a time.
#
# metric: misses counted per page exactly like online_sim, plus
#   first_touch = one lookup per (request, segment), the part a policy can actually influence.
import bisect
import heapq
import sys
from collections import OrderedDict

from audit_common import load, PUBLISHED_CAP
from online_sim import LiveSegmentIndex, PAGE_SECTORS


class LRU:
    def __init__(s, cap):
        s.cap, s.c = cap, OrderedDict()
    def __contains__(s, k):
        return k in s.c
    def on_hit(s, k, req):
        s.c.move_to_end(k)
    def on_insert(s, k, req, from_write=False, length=0):
        if len(s.c) >= s.cap:
            s.c.popitem(last=False)
        s.c[k] = True
    def remove(s, k):
        s.c.pop(k, None)
    def split(s, sib, k):
        # same recency as sibling: simplified to the sibling's slot with the same semantics
        if sib not in s.c:
            return
        if len(s.c) >= s.cap:
            s.c.popitem(last=False)
        if sib not in s.c:
            s.c[k] = True
            return
        tail = []
        while True:
            x = next(reversed(s.c))
            if x == sib:
                break
            tail.append(x)
            del s.c[x]
        s.c[k] = True
        for x in reversed(tail):
            s.c[x] = True


class SLRU:
    def __init__(s, cap, frac=.5):
        s.cap, s.pro, s.prob = cap, OrderedDict(), OrderedDict()
        s.cp = max(int(cap * frac), 1)
    def __contains__(s, k):
        return k in s.pro or k in s.prob
    def _ev(s):
        if len(s.pro) + len(s.prob) >= s.cap:
            if s.prob:
                s.prob.popitem(last=False)
            elif s.pro:
                s.pro.popitem(last=False)
    def _dem(s):
        if len(s.pro) > s.cp:
            k, _ = s.pro.popitem(last=False)
            s.prob[k] = True
    def on_hit(s, k, req):
        if k in s.pro:
            s.pro.move_to_end(k)
        else:
            del s.prob[k]
            s.pro[k] = True
            s._dem()
    def on_insert(s, k, req, from_write=False, length=0):
        s._ev()
        s.prob[k] = True
    def remove(s, k):
        s.pro.pop(k, None)
        s.prob.pop(k, None)
    def split(s, sib, k):
        for od, prot in ((s.pro, True), (s.prob, False)):
            if sib in od:
                s._ev()
                if sib not in od:
                    s.prob[k] = True
                    return
                tail = []
                while True:
                    x = next(reversed(od))
                    if x == sib:
                        break
                    tail.append(x)
                    del od[x]
                od[k] = True
                for x in reversed(tail):
                    od[x] = True
                if prot:
                    s._dem()
                return


class LFU:
    """LFU-DA with the same persistent frequency table as build_and_run_lfu."""
    def __init__(s, cap):
        s.cap, s.c, s.f, s.pr, s.h, s.L, s.q = cap, set(), {}, {}, [], 0, 0
    def __contains__(s, k):
        return k in s.c
    def _push(s, k, v):
        s.q += 1
        s.pr[k] = v
        heapq.heappush(s.h, (v, s.q, k))
    def _ev(s):
        if len(s.c) >= s.cap:
            while s.h:
                v, _, k = heapq.heappop(s.h)
                if k in s.c and s.pr.get(k) == v:
                    s.L = v
                    s.c.discard(k)
                    s.pr.pop(k, None)
                    break
    def count(s, k):
        s.f[k] = s.f.get(k, 0) + 1
    def on_hit(s, k, req):
        s._push(k, s.L + s.f.get(k, 0))
    def on_insert(s, k, req, from_write=False, length=0):
        s._ev()
        s.c.add(k)
        if from_write:
            s.f[k] = 1
        s._push(k, s.L + s.f.get(k, 0))
    def remove(s, k):
        s.c.discard(k)
        s.pr.pop(k, None)
        s.f.pop(k, None)
    def split(s, sib, k):
        if sib in s.c:
            s.f[k] = s.f.get(sib, 0)
            h = s.pr.get(sib, s.L)
            s._ev()
            s.c.add(k)
            s._push(k, h)


class Belady:
    def __init__(s, cap, future):
        s.cap, s.c, s.h, s.pr, s.fut = cap, set(), [], {}, future
    def __contains__(s, k):
        return k in s.c
    def _next(s, k, idx):
        l = s.fut.get(k)
        if not l:
            return float("inf")
        i = bisect.bisect_right(l, idx)
        return l[i] if i < len(l) else float("inf")
    def _push(s, k, idx):
        p = s._next(k, idx)
        s.pr[k] = p
        heapq.heappush(s.h, (-p, k))
    def _ev(s):
        if len(s.c) >= s.cap:
            while s.h:
                n, k = heapq.heappop(s.h)
                if k in s.c and s.pr.get(k) == -n:
                    s.c.discard(k)
                    s.pr.pop(k, None)
                    break
    def on_hit(s, k, req):
        s._push(k, req)
    def on_insert(s, k, req, from_write=False, length=0, bypass=False):
        if bypass and s.cap <= len(s.c) and s._next(k, req) == float("inf"):
            return
        s._ev()
        s.c.add(k)
        s._push(k, req)
    def remove(s, k):
        s.c.discard(k)
        s.pr.pop(k, None)
    def split(s, sib, k, idx=0):
        if sib in s.c:
            s._ev()
            s.c.add(k)
            s._push(k, idx)


def iter_segments(chunk, cut256):
    s, l = chunk[0], 0
    def out(s, l):
        if not cut256:
            yield s, l
        else:
            a = s
            end = s + l
            while a <= end:
                b = min(end, a // 256 * 256 + 255)
                yield a, b - a
                a = b + 1
    for p, c in zip(chunk, chunk[1:]):
        if c == p + 1:
            l += 1
        else:
            yield from out(s, l)
            s, l = c, 0
    yield from out(s, l)


def future_table(ev, buf_size, cut256, serve_buffer):
    live, buf, bs, fut = LiveSegmentIndex(), [], set(), {}
    def fl():
        if not buf:
            return
        chunk = sorted(set(buf))
        buf.clear()
        bs.clear()
        for a, l in iter_segments(chunk, cut256):
            live.insert(a, l)
    for idx, (ts, lba, size, op) in enumerate(ev):
        sp = lba // PAGE_SECTORS
        ep = (lba + max(size, 1) - 1) // PAGE_SECTORS
        if op == "W":
            for p in range(sp, ep + 1):
                buf.append(p)
                bs.add(p)
            if len(buf) >= buf_size:
                fl()
        else:
            for p in range(sp, ep + 1):
                if serve_buffer and p in bs:
                    continue
                k = live.find(p)
                if k is not None:
                    fut.setdefault(k, []).append(idx)
    fl()
    return fut


def run(ev, policy, cap, buf_size=256, per_request=False, write_insert=True, serve_buffer=False,
        cut256=False, bypass=False):
    """per_request: each segment is touched at most once per request for policy state.
    write_insert: newly learned segments enter the cache at flush.
    serve_buffer: reads of pages still in the data buffer need no translation.
    cut256: segments stop at 256-LPA group boundaries like LeaFTL."""
    if policy == "LRU":
        c = LRU(cap)
    elif policy == "SLRU":
        c = SLRU(cap)
    elif policy == "LFU":
        c = LFU(cap)
    else:
        c = Belady(cap, future_table(ev, buf_size, cut256, serve_buffer))
    is_or = policy == "Oracle"
    is_lfu = policy == "LFU"
    live, buf, bs = LiveSegmentIndex(), [], set()
    hits = total = first = first_hit = buffered = 0
    cur_idx = 0

    def reg(a, l):
        k, removed, trimmed = live.insert(a, l)
        for r in removed:
            c.remove(r)
        sib = None
        for sid, _l, is_new in trimmed:
            if is_new:
                if sib is not None:
                    if is_or:
                        c.split(sib, sid, cur_idx)
                    else:
                        c.split(sib, sid)
            else:
                sib = sid
        if write_insert:
            if k in c:
                c.on_hit(k, cur_idx)
            else:
                c.on_insert(k, cur_idx, from_write=True)
        elif is_lfu:
            c.f[k] = 1

    def fl():
        if not buf:
            return
        chunk = sorted(set(buf))
        buf.clear()
        bs.clear()
        for a, l in iter_segments(chunk, cut256):
            reg(a, l)

    for idx, (ts, lba, size, op) in enumerate(ev):
        cur_idx = idx
        sp = lba // PAGE_SECTORS
        ep = (lba + max(size, 1) - 1) // PAGE_SECTORS
        if op == "W":
            for p in range(sp, ep + 1):
                buf.append(p)
                bs.add(p)
            if len(buf) >= buf_size:
                fl()
        else:
            seen = None
            for p in range(sp, ep + 1):
                if serve_buffer and p in bs:
                    buffered += 1
                    continue
                k = live.find(p)
                if k is None:
                    continue
                total += 1
                repeat = seen == k
                if not repeat:
                    first += 1
                    seen = k
                hit = k in c
                if hit:
                    hits += 1
                    if not repeat:
                        first_hit += 1
                skip_state = per_request and repeat
                if is_lfu and not skip_state:
                    c.count(k)
                if hit:
                    if not skip_state:
                        c.on_hit(k, idx)
                else:
                    if bypass and is_or:
                        c.on_insert(k, idx, bypass=True)
                    else:
                        c.on_insert(k, idx)
    fl()
    miss = total - hits
    return dict(hits=hits, total=total, ratio=hits / total if total else 0, first=first, first_hit=first_hit,
                first_ratio=first_hit / first if first else 0, miss=miss, buffered=buffered)


EXPS = {
    # baseline replication; must equal results_main_capacity01_final.txt
    "base": dict(),
    "per_req": dict(per_request=True),
    "no_write_ins": dict(write_insert=False),
    "no_write_ins+per_req": dict(write_insert=False, per_request=True),
    "no_write_ins+bypass": dict(write_insert=False, bypass=True),
    "serve_buf": dict(serve_buffer=True),
    "buf2048": dict(buf_size=2048),
    "cut256": dict(cut256=True),
}

if __name__ == "__main__":
    name, exp, policy = sys.argv[1], sys.argv[2], sys.argv[3]
    cap = int(sys.argv[4]) if len(sys.argv) > 4 else PUBLISHED_CAP[name]
    r = run(load(name), policy, cap, **EXPS[exp])
    print(f"{name}\t{exp}\t{policy}\tcap={cap}\tratio={r['ratio']:.4f}\thits={r['hits']}\ttotal={r['total']}\t"
          f"miss={r['miss']}\tfirst={r['first']}\tfirst_hit={r['first_hit']}\tfirst_ratio={r['first_ratio']:.4f}\t"
          f"buffered={r['buffered']}", flush=True)
