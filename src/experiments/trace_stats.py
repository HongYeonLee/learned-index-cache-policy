# Read ratio and true 0.1% capacity (unique pages over all request pages) per trace. Also caches events.
import sys
from concurrent.futures import ProcessPoolExecutor

from audit_common import load
from online_sim import PAGE_SECTORS


def job(t):
    ev = load(t)
    pages, rq, rp, wp = set(), 0, 0, 0
    for ts, lba, size, op in ev:
        sp, ep = lba // PAGE_SECTORS, (lba + max(size, 1) - 1) // PAGE_SECTORS
        pages.update(range(sp, ep + 1))
        if op == "R":
            rq += 1
            rp += ep - sp + 1
        else:
            wp += ep - sp + 1
    return t, len(ev), rq / len(ev), rp / (rp + wp), len(pages), int(len(pages) * 0.001)


if __name__ == "__main__":
    with ProcessPoolExecutor(6) as ex:
        for t, n, rr, rpr, u, cap in ex.map(job, sys.argv[1].split(",")):
            print(f"{t}\tevents={n}\tread_req={rr*100:.1f}%\tread_pages={rpr*100:.1f}%\tunique_pages={u}\tcap0.1%={cap}", flush=True)
