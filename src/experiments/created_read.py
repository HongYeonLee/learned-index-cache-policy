# Direct count: of the segments created by writes, how many are ever read before they disappear?
from concurrent.futures import ProcessPoolExecutor

from audit_common import load
from online_sim import LiveSegmentIndex, PAGE_SECTORS, GROUP_SIZE


def job(t):
    live, buf = LiveSegmentIndex(), []
    created = {}      # seg_id -> length (write-created only, split right pieces excluded)
    read_ids = set()
    lookups_created = lookups_total = 0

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
                created[live.insert(s, l)[0]] = l
                s, l = q, 0
        created[live.insert(s, l)[0]] = l

    for ts, lba, size, op in load(t):
        sp, ep = lba // PAGE_SECTORS, (lba + max(size, 1) - 1) // PAGE_SECTORS
        if op == "W":
            buf.extend(range(sp, ep + 1))
            if len(buf) >= GROUP_SIZE:
                fl()
        else:
            prev = None
            for p in range(sp, ep + 1):
                k = live.find(p)
                if k is not None and k != prev:
                    prev = k
                    lookups_total += 1
                    read_ids.add(k)
    fl()
    n = len(created)
    r = sum(1 for k in created if k in read_ids)
    return t, n, r, lookups_total, len(live.by_start)


if __name__ == "__main__":
    with ProcessPoolExecutor(3) as ex:
        for t, n, r, lk, alive in ex.map(job, ("homes", "proj_3", "hm_0")):
            print(f"{t}: created={n} ever_read={r} ({r/n*100:.1f}%) never_read={n-r} ({(n-r)/n*100:.1f}%) "
                  f"read_requests_per_segment_lookup={lk} created_per_lookup={n/lk:.2f} alive_at_end={alive}", flush=True)
