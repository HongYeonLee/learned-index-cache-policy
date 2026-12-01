# Splits per-request segment lookups into the first read of a segment vs later reads, and counts
# hits and misses of each. A split right piece inherits "already read" from its parent.
from concurrent.futures import ProcessPoolExecutor

from audit_common import load
from online_sim import LiveSegmentIndex, PAGE_SECTORS, GROUP_SIZE
from more_policies import LRU, run as _unused  # noqa: F401
from wq_sweep import WriteQSLRU
from audit_sim import Belady, future_table


class OracleAdapter:
    def __init__(s, cap, fut):
        s.b = Belady(cap, fut)
        s.idx = 0
    def size(s): return len(s.b.c)
    def __contains__(s, k): return k in s.b
    def set_len(s, k, l): pass
    def hit(s, k): s.b.on_hit(k, s.idx)
    def miss(s, k): s.b.on_insert(k, s.idx)
    write = miss
    def remove(s, k): s.b.remove(k)
    def split(s, sib, k): s.b.split(sib, k, s.idx)


def job(a):
    t, cap, name = a
    ev = load(t)
    if name == "LRU":
        c = LRU(cap)
    elif name == "WQ-SLRU(10%)":
        c = WriteQSLRU(cap, .1)
    else:
        c = OracleAdapter(cap, future_table(ev, GROUP_SIZE, False, False))
    live, buf, seen = LiveSegmentIndex(), [], set()
    fh = fm = rh = rm = 0
    idx_box = [0]

    def reg(a_, l):
        k, removed, trimmed = live.insert(a_, l)
        for r in removed:
            c.remove(r)
            seen.discard(r)
        sib = None
        for sid, ln, is_new in trimmed:
            if is_new:
                if sib is not None:
                    if sib in seen:
                        seen.add(sid)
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

    for idx, (ts, lba, size, op) in enumerate(ev):
        if name == "Oracle":
            c.idx = idx
        sp, ep = lba // PAGE_SECTORS, (lba + max(size, 1) - 1) // PAGE_SECTORS
        if op == "W":
            buf.extend(range(sp, ep + 1))
            if len(buf) >= GROUP_SIZE:
                fl()
        else:
            prev = None
            for p in range(sp, ep + 1):
                k = live.find(p)
                if k is None or k == prev:
                    continue
                prev = k
                is_first = k not in seen
                seen.add(k)
                if k in c:
                    c.hit(k)
                    if is_first:
                        fh += 1
                    else:
                        rh += 1
                else:
                    c.miss(k)
                    if is_first:
                        fm += 1
                    else:
                        rm += 1
    return t, cap, name, fh, fm, rh, rm


if __name__ == "__main__":
    jobs = [(t, c, n) for t, c in (("homes", 4542), ("hm_0", 610), ("proj_3", 1533)) for n in ("LRU", "WQ-SLRU(10%)", "Oracle")]
    with ProcessPoolExecutor(6) as ex:
        for t, c, n, fh, fm, rh, rm in ex.map(job, jobs):
            tot = fh + fm + rh + rm
            print(f"{t} cap={c} {n}: lookups={tot} | 처음읽기 total={fh+fm} hit={fh} miss={fm} | "
                  f"다시읽기 total={rh+rm} hit={rh} miss={rm} | first_ratio={(fh+rh)/tot:.4f}", flush=True)
