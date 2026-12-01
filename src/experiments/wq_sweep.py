# WriteQ queue-size sweep, with the main cache as LRU or SLRU.
import sys
from collections import OrderedDict
from concurrent.futures import ProcessPoolExecutor

from audit_common import load
from online_sim import insert_after
from more_policies import Base, WriteQ, POL, run, CAPS

FRACS = (.05, .1, .2, .3, .5)
# WriteQ-LRU at 10% measured in the previous run; must be reproduced
PREV = {("proj_3", 498): 3668047, ("proj_3", 1533): 3683348, ("hm_0", 390): 888831, ("hm_0", 610): 899301,
        ("homes", 1684): 136286, ("homes", 4542): 138561}


class WriteQSLRU(Base):
    """Writes wait in a FIFO. A read there promotes to protected (its second access, as in SLRU where
    a written segment that gets read moves to protected). Read misses enter probationary."""
    def __init__(s, cap, frac):
        super().__init__(cap)
        s.q, s.prob, s.pro = OrderedDict(), OrderedDict(), OrderedDict()
        s.qcap = max(int(cap * frac), 1)
        s.pcap = max(int((cap - s.qcap) * .5), 1)
    def size(s): return len(s.q) + len(s.prob) + len(s.pro)
    def __contains__(s, k): return k in s.q or k in s.prob or k in s.pro
    def _ev(s):
        if s.size() >= s.cap:
            if s.q and (len(s.q) >= s.qcap or not (s.prob or s.pro)):
                s.q.popitem(last=False)
            elif s.prob:
                s.prob.popitem(last=False)
            else:
                s.pro.popitem(last=False)
    def _dem(s):
        if len(s.pro) > s.pcap:
            k, _ = s.pro.popitem(last=False)
            s.prob[k] = True
    def hit(s, k):
        if k in s.pro:
            s.pro.move_to_end(k)
            return
        (s.q if k in s.q else s.prob).pop(k)
        s.pro[k] = True
        s._dem()
    def miss(s, k):
        s._ev()
        s.prob[k] = True
    def write(s, k):
        s._ev()
        s.q[k] = True
    def remove(s, k):
        for od in (s.q, s.prob, s.pro):
            od.pop(k, None)
    def split(s, sib, k):
        for od in (s.q, s.prob, s.pro):
            if sib in od:
                s._ev()
                if sib in od:
                    insert_after(od, sib, k)
                    if od is s.pro:
                        s._dem()
                else:
                    s.prob[k] = True
                return


for f in FRACS:
    POL[f"WQ-LRU({int(f*100)}%)"] = lambda c, f=f: WriteQ(c, f)
    POL[f"WQ-SLRU({int(f*100)}%)"] = lambda c, f=f: WriteQSLRU(c, f)
NAMES = [f"WQ-LRU({int(f*100)}%)" for f in FRACS] + [f"WQ-SLRU({int(f*100)}%)" for f in FRACS]


def job(a):
    t, c, p = a
    return (t, c, p, *run(load(t), p, c))


if __name__ == "__main__":
    traces, workers = sys.argv[1].split(","), int(sys.argv[2])
    jobs = [(t, c, p) for t in traces for c in CAPS[t] for p in NAMES]
    with ProcessPoolExecutor(workers) as ex:
        for t, c, p, h, tot, f, fh, ms in ex.map(job, jobs):
            chk = ""
            if p == "WQ-LRU(10%)":
                chk = " check=" + ("OK" if h == PREV[(t, c)] else f"MISMATCH expected {PREV[(t, c)]}")
            over = " OVER_CAPACITY" if ms > c else ""
            print(f"{t}\tcap={c}\t{p}\thits={h}\ttotal={tot}\tratio={h/tot:.4f}\tfirst_ratio={fh/f:.4f}{chk}{over}", flush=True)
