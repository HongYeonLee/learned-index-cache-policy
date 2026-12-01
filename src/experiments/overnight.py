# Overnight: wait for the MSR capacity sweep, pick the read-intensive trace (read requests >= 70%) with the
# largest Oracle - LRU hit-ratio gap at 0.1% capacity, then run every policy over the same 6 capacity levels.
# Repo policies are called from online_sim unmodified (same functions as the Excel 메인비교 columns).
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor

from audit_common import load, LOG_DIR
import online_sim as O
import more_policies as M
from wq_sweep import WriteQSLRU

SWEEP_LOG = os.path.join(LOG_DIR, "capacity_sweep_msr.log")   # output of meeting_exp.py on the MSR traces
CANDIDATES = {"hm_1": 51, "mds_1": 22118, "prn_1": 21209}   # read requests 95.3%, 92.9%, 75.3%
LEVELS = 6
EXPECTED_LINES = 5 * LEVELS * 3

M.POL["WQ-SLRU(10%)"] = lambda c: WriteQSLRU(c, .1)
REPO = {
    "NoLI-LRU(page)": lambda ev, c: O.build_and_run_page_level(ev, c),
    "LI-LRU": lambda ev, c: O.build_and_run(ev, c),
    "LI-LC(w=64)": lambda ev, c: O.build_and_run_window(ev, c, 64),
    "LI-LFU": lambda ev, c: O.build_and_run_lfu(ev, c),
    "SLRU": lambda ev, c: O.build_and_run_slru(ev, c),
    "Freq+Length": lambda ev, c: O.build_and_run_freq_length(ev, c),
    "Oracle": lambda ev, c: O.build_and_run_oracle(ev, c),
}
EXTRA = ["WQ-SLRU(10%)", "ARC", "S3-FIFO(t=1)", "W-TinyLFU", "LearnedLenFreq"]


def read_sweep():
    rows = {}
    try:
        with open(SWEEP_LOG, "rb") as f:
            data = f.read()
    except OSError:
        return rows
    text = data.decode("utf-16", errors="replace") if b"\x00" in data[:200] else data.decode("utf-8-sig", errors="replace")
    for line in text.splitlines():
        p = line.split("\t")
        if len(p) > 4 and p[1].startswith("cap="):
            rows[(p[0], int(p[1][4:]), p[2])] = (float(p[3].split("=")[1]), p[5].split("=")[1])
    return rows


def job(a):
    t, c, p = a
    ev = load(t)
    t0 = time.time()
    if p in REPO:
        h, tot = REPO[p](ev, c)
    else:
        h, tot, *_ = M.run(ev, p, c)
    return t, c, p, h, tot, time.time() - t0


if __name__ == "__main__":
    workers = int(sys.argv[1])
    # wait for the whole sweep (memory); fall back if its output stops growing for 2 hours
    last_n, last_change = -1, time.time()
    while True:
        rows = read_sweep()
        if len(rows) >= EXPECTED_LINES:
            break
        if len(rows) != last_n:
            last_n, last_change = len(rows), time.time()
        have = all((t, c, p) in rows for t, c in CANDIDATES.items() for p in ("LRU", "Oracle"))
        if have and time.time() - last_change > 7200:
            print("sweep output stalled; proceeding with available rows", flush=True)
            break
        time.sleep(60)
    gaps = []
    for t, c in CANDIDATES.items():
        lru, cov = rows[(t, c, "LRU")]
        orc, _ = rows[(t, c, "Oracle")]
        gaps.append((orc - lru, t, c, lru, orc, cov))
        print(f"candidate {t} cap={c} LRU={lru:.4f} Oracle={orc:.4f} gap={orc-lru:.4f} covered={cov}", flush=True)
    gap, t, c, *_ = max(gaps)
    print(f"CHOSEN {t} (gap {gap:.4f})", flush=True)
    jobs = [(t, max(c >> k, 1), p) for k in range(LEVELS) for p in list(REPO) + EXTRA]
    with ProcessPoolExecutor(workers) as ex:
        for t, c, p, h, tot, sec in ex.map(job, jobs):
            print(f"{t}\tcap={c}\t{p}\thits={h}\ttotal={tot}\tratio={h/max(tot,1):.4f}\tsec={sec:.0f}", flush=True)
    print("DONE", flush=True)
