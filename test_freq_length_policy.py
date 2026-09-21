# 신규 제안 정책(Freq+Length 결합형) 검증
# capacity: 0.1/0.5/1.0/3.0% (analyze_reuse_predictors.py와 동일 기준으로 비교)
# 비교군: 1.NoLI-LRU / 2.LI-LRU / 3.LI-LFU(freq만) / 4.LI-Freq+Length(신규) / 5.Oracle
import glob
import sys
import time
from parse_trace import parse_trace_multi
from online_sim import (
    build_and_run,
    build_and_run_page_level,
    build_and_run_lfu,
    build_and_run_freq_length,
    build_and_run_oracle,
    PAGE_SECTORS,
)

pattern = sys.argv[1] if len(sys.argv) > 1 else r"C:\Users\user\Downloads\homes\*.blkparse"
paths = sorted(glob.glob(pattern))

t0 = time.time()
events = parse_trace_multi(paths)
print(f"전체 이벤트: {len(events)} (파싱 {time.time()-t0:.1f}초)", flush=True)

unique_pages = len(set(lba // PAGE_SECTORS for (ts, lba, size, rw) in events))
print(f"유니크 페이지: {unique_pages}", flush=True)
print(flush=True)

fracs = [0.001, 0.003, 0.005, 0.007, 0.01, 0.03]
capacities = [max(int(unique_pages * f), 1) for f in fracs]

header = (f"{'capacity(%)':>12} | {'1.NoLI-LRU':>10} | {'2.LI-LRU':>10} | {'3.LI-LFU':>10} "
          f"| {'4.Freq+Len':>10} | {'5.Oracle':>10} | 4/5(vs Oracle) | 4 vs 2(LRU 대비) | 4 vs 3(LFU 대비)")
print(header, flush=True)

for frac, c in zip(fracs, capacities):
    t0 = time.time()
    rh1, rt1 = build_and_run_page_level(events, c)
    r1 = rh1 / rt1 if rt1 else float("nan")
    t1 = time.time()
    rh2, rt2 = build_and_run(events, c)
    r2 = rh2 / rt2 if rt2 else float("nan")
    t2 = time.time()
    rh3, rt3 = build_and_run_lfu(events, c)
    r3 = rh3 / rt3 if rt3 else float("nan")
    t3 = time.time()
    rh4, rt4 = build_and_run_freq_length(events, c)
    r4 = rh4 / rt4 if rt4 else float("nan")
    t4 = time.time()
    rh5, rt5 = build_and_run_oracle(events, c)
    r5 = rh5 / rt5 if rt5 else float("nan")
    t5 = time.time()
    pct_oracle = r4 / r5 * 100 if r5 else float("nan")
    pct_vs_lru = (r4 / r2 - 1) * 100 if r2 else float("nan")
    pct_vs_lfu = (r4 / r3 - 1) * 100 if r3 else float("nan")
    print(f"{frac*100:11.2f}% | {r1:10.4f} | {r2:10.4f} | {r3:10.4f} | {r4:10.4f} | {r5:10.4f} "
          f"| {pct_oracle:13.1f}% | {pct_vs_lru:+14.1f}% | {pct_vs_lfu:+14.1f}%   "
          f"(NoLI {t1-t0:.0f}s, LRU {t2-t1:.0f}s, LFU {t3-t2:.0f}s, F+L {t4-t3:.0f}s, Oracle {t5-t4:.0f}s)",
          flush=True)
