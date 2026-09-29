# MSR Cambridge proj 트레이스: Oracle / NoLI-LRU / LI-LRU 핵심 비교
import glob
import sys
import time
from parse_msr_trace import parse_msr_trace_multi
from online_sim import build_and_run, build_and_run_page_level, build_and_run_oracle, PAGE_SECTORS

pattern = sys.argv[1] if len(sys.argv) > 1 else r"C:\Users\user\Downloads\MSR-Cambridge\proj_*.csv.gz"
paths = sorted(glob.glob(pattern))

t0 = time.time()
events = parse_msr_trace_multi(paths)
print(f"전체 이벤트: {len(events)} (파싱 {time.time()-t0:.1f}초)")

unique_pages = len(set(lba // PAGE_SECTORS for (ts, lba, size, rw) in events))
r_total = sum(1 for (ts, lba, size, rw) in events if rw == "R")
print(f"유니크 페이지: {unique_pages}, read 이벤트: {r_total}")
print()

fracs = [0.001, 0.003, 0.005, 0.01, 0.03]
header = f"{'capacity(%)':>12} | {'1.NoLI-LRU':>10} | {'2.LI-LRU':>10} | {'3.Oracle':>10} | LRU/Oracle"
print(header)

for frac in fracs:
    capacity = max(int(unique_pages * frac), 1)
    t0 = time.time()
    rh1, rt1 = build_and_run_page_level(events, capacity)
    ratio1 = rh1 / rt1 if rt1 else float("nan")
    t1 = time.time()
    rh2, rt2 = build_and_run(events, capacity)
    ratio2 = rh2 / rt2 if rt2 else float("nan")
    t2 = time.time()
    rh3, rt3 = build_and_run_oracle(events, capacity)
    ratio3 = rh3 / rt3 if rt3 else float("nan")
    t3 = time.time()
    pct = ratio2 / ratio3 * 100 if ratio3 else float("nan")
    print(f"{frac*100:11.2f}% | {ratio1:10.4f} | {ratio2:10.4f} | {ratio3:10.4f} | {pct:7.1f}%   "
          f"(NoLI {t1-t0:.0f}s, LI {t2-t1:.0f}s, Oracle {t3-t2:.0f}s)")
