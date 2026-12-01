# SLRU whose probationary eviction picks the shortest segment among the oldest `frac` of that queue.
# frac=0 is plain SLRU and must reproduce build_and_run_slru exactly.
import itertools
import sys
from collections import OrderedDict
from concurrent.futures import ProcessPoolExecutor

from audit_common import load
from online_sim import LiveSegmentIndex, PAGE_SECTORS, GROUP_SIZE, insert_after

CAPS = {"proj_3": (498, 1533), "hm_0": (390, 610), "homes": (1684, 4542)}
SLRU_HITS = {("proj_3", 498): 3668228, ("hm_0", 390): 889827, ("homes", 1684): 136009,
             ("proj_3", 1533): 3685375, ("hm_0", 610): 897977, ("homes", 4542): 137451}


def run(events, capacity, frac):
    live = LiveSegmentIndex()
    buf = []
    pro, prob = OrderedDict(), OrderedDict()
    cap_pro = max(int(capacity * .5), 1)
    LEN = {}
    hits = total = first = first_hit = 0

    def evict():
        if len(pro) + len(prob) >= capacity:
            if prob:
                if frac == 1:  # window=1: plain SLRU
                    prob.popitem(last=False)
                else:
                    v = min(itertools.islice(prob, frac), key=lambda k: LEN.get(k, 0))  # oldest wins ties
                    del prob[v]
            elif pro:
                pro.popitem(last=False)

    def demote():
        if len(pro) > cap_pro:
            k, _ = pro.popitem(last=False)
            prob[k] = True

    def reg(s, l):
        k, removed, trimmed = live.insert(s, l)
        for r in removed:
            pro.pop(r, None)
            prob.pop(r, None)
            LEN.pop(r, None)
        LEN[k] = l
        sib = None
        for sid, ln, is_new in trimmed:
            LEN[sid] = ln
            if is_new:
                if sib is not None and sib in pro:
                    evict()
                    if sib in pro:
                        insert_after(pro, sib, sid)
                        demote()
                    else:
                        prob[sid] = True
                elif sib is not None and sib in prob:
                    evict()
                    if sib in prob:
                        insert_after(prob, sib, sid)
                    else:
                        prob[sid] = True
            else:
                sib = sid
        evict()
        prob[k] = True

    def flush():
        if not buf:
            return
        ch = sorted(set(buf))
        buf.clear()
        s, l = ch[0], 0
        for p, c in zip(ch, ch[1:]):
            if c == p + 1:
                l += 1
            else:
                reg(s, l)
                s, l = c, 0
        reg(s, l)

    for ts, lba, size, op in events:
        sp, ep = lba // PAGE_SECTORS, (lba + max(size, 1) - 1) // PAGE_SECTORS
        if op == "W":
            buf.extend(range(sp, ep + 1))
            if len(buf) >= GROUP_SIZE:
                flush()
        else:
            prev = None
            for p in range(sp, ep + 1):
                k = live.find(p)
                if k is None:
                    continue
                total += 1
                new_req = k != prev
                prev = k
                first += new_req
                if k in pro:
                    hits += 1
                    first_hit += new_req
                    pro.move_to_end(k)
                elif k in prob:
                    hits += 1
                    first_hit += new_req
                    del prob[k]
                    pro[k] = True
                    demote()
                else:
                    evict()
                    prob[k] = True
    flush()
    return hits, total, first, first_hit


def job(a):
    t, cap, frac = a
    h, tot, f, fh = run(load(t), cap, frac)
    return t, cap, frac, h, tot, f, fh


if __name__ == "__main__":
    traces, workers = sys.argv[1].split(","), int(sys.argv[2])
    jobs = [(t, c, w) for t in traces for c in CAPS[t] for w in (1, 4, 16, 64, 128, 256)]
    with ProcessPoolExecutor(workers) as ex:
        for t, c, w, h, tot, f, fh in ex.map(job, jobs):
            chk = ""
            if w == 1:
                chk = " check=" + ("OK" if h == SLRU_HITS[(t, c)] else f"MISMATCH expected {SLRU_HITS[(t, c)]}")
            print(f"{t}\tcap={c}\twindow={w}\thits={h}\ttotal={tot}\tratio={h/tot:.4f}\tfirst_ratio={fh/f:.4f}{chk}", flush=True)
