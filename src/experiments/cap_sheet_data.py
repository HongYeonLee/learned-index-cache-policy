# Collect LRU/LFU/Oracle hit ratios of the capacity sweep (meeting_exp.py logs) into the rows of the
# Excel "capacity 축소" sheet. Prints TSV: trace, capacity(%), capacity(entries), LRU, LFU, Oracle, covered read pages(%).
import os

from audit_common import LOG_DIR

FILES = [os.path.join(LOG_DIR, "capacity_sweep_homes.log"), os.path.join(LOG_DIR, "capacity_sweep_msr.log")]
ORDER = ["homes", "proj_3", "hm_0", "hm_1", "prn_1"]

rows = {}
for fn in FILES:
    for line in open(fn, encoding="utf-8-sig", errors="replace"):
        p = line.rstrip("\n").split("\t")
        if len(p) > 5 and p[1].startswith("cap="):
            rows[(p[0], int(p[1][4:]), p[2])] = (p[3].split("=")[1], p[5].split("=")[1])
for t in ORDER:
    caps = sorted({c for (tt, c, _) in rows if tt == t}, reverse=True)
    assert len(caps) == 6, (t, caps)
    for k, c in enumerate(caps):
        print("\t".join([t, f"{0.1 / 2 ** k:g}", str(c), rows[(t, c, "LRU")][0], rows[(t, c, "LFU")][0],
                         rows[(t, c, "Oracle")][0], rows[(t, c, "LRU")][1].rstrip("%")]))
