# How large does the write queue really get, and where do evictions come from?
from concurrent.futures import ProcessPoolExecutor

from audit_common import load
from more_policies import POL, run
from wq_sweep import WriteQSLRU

STATE = {}


class Probe(WriteQSLRU):
    def __init__(s, cap, frac):
        super().__init__(cap, frac)
        s.sum = s.n = s.maxq = s.over = 0
        s.ev_q = s.ev_prob = s.ev_pro = 0
        STATE["p"] = s
    def _ev(s):
        if s.size() >= s.cap:
            if s.q and (len(s.q) >= s.qcap or not (s.prob or s.pro)):
                s.ev_q += 1
            elif s.prob:
                s.ev_prob += 1
            else:
                s.ev_pro += 1
        super()._ev()
    def write(s, k):
        super().write(k)
        l = len(s.q)
        s.sum += l
        s.n += 1
        s.maxq = max(s.maxq, l)
        s.over += l > s.qcap


POL["probe"] = lambda c: Probe(c, .1)


def job(a):
    t, c = a
    h, tot, *_ = run(load(t), "probe", c)
    p = STATE["p"]
    return t, c, h, p.qcap, p.sum / max(p.n, 1), p.maxq, p.over / max(p.n, 1), p.ev_q, p.ev_prob, p.ev_pro


if __name__ == "__main__":
    with ProcessPoolExecutor(3) as ex:
        for t, c, h, qc, avg, mx, ov, eq, ep, epro in ex.map(job, (("homes", 4542), ("hm_0", 610), ("proj_3", 1533))):
            tot = eq + ep + epro
            print(f"{t} cap={c} hits={h} qcap={qc} | queue avg={avg:.0f} ({avg/c*100:.1f}% of cache) max={mx} "
                  f"above_10%={ov*100:.1f}% of writes | evictions q={eq} ({eq/max(tot,1)*100:.1f}%) prob={ep} pro={epro}", flush=True)
