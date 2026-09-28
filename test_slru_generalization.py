# SLRU 일반화 검증: read 비중이 다른 트레이스에서도 SLRU가 LRU/LFU를 이기는지
# - proj_3 (MSR Cambridge): read 비율 약 94.8% (read 위주, 압축 거의 없음)
# - hm_0   (MSR Cambridge): read 비율 약 35.5% (write가 더 많지만 homes보다는 균형적)
import time
from parse_msr_trace import parse_msr_trace_multi
from online_sim import (
    build_and_run,
    build_and_run_page_level,
    build_and_run_lfu,
    build_and_run_slru,
    build_and_run_oracle,
    PAGE_SECTORS,
)

TRACES = [
    ("proj_3 (read-heavy)", r"C:\Users\user\Downloads\MSR-Cambridge\proj_3.csv.gz"),
    ("hm_0 (balanced-ish, write 65%)", r"C:\Users\user\Downloads\MSR-Cambridge\hm_0.csv.gz"),
]

fracs = [0.001, 0.003, 0.005, 0.007, 0.01, 0.03]

for name, path in TRACES:
    print(f"===== {name} =====", flush=True)
    t0 = time.time()
    events = parse_msr_trace_multi([path])
    print(f"이벤트: {len(events)} (파싱 {time.time()-t0:.1f}초)", flush=True)
    r_total = sum(1 for (ts, lba, size, rw) in events if rw == "R")
    print(f"read 비율: {r_total/len(events)*100:.1f}%", flush=True)

    unique_pages = len(set(lba // PAGE_SECTORS for (ts, lba, size, rw) in events))
    print(f"유니크 페이지: {unique_pages}", flush=True)

    capacities = [max(int(unique_pages * f), 1) for f in fracs]
    header = (f"{'capacity(%)':>12} | {'NoLI-LRU':>10} | {'LI-LRU':>10} | {'LI-LFU':>10} "
              f"| {'SLRU':>10} | {'Oracle':>10} | SLRU vs LRU | SLRU vs LFU")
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
        rh4, rt4 = build_and_run_slru(events, c)
        r4 = rh4 / rt4 if rt4 else float("nan")
        t4 = time.time()
        rh5, rt5 = build_and_run_oracle(events, c)
        r5 = rh5 / rt5 if rt5 else float("nan")
        t5 = time.time()
        pct_vs_lru = (r4 / r2 - 1) * 100 if r2 else float("nan")
        pct_vs_lfu = (r4 / r3 - 1) * 100 if r3 else float("nan")
        print(f"{frac*100:11.2f}% | {r1:10.4f} | {r2:10.4f} | {r3:10.4f} | {r4:10.4f} | {r5:10.4f} "
              f"| {pct_vs_lru:+10.1f}% | {pct_vs_lfu:+10.1f}%   "
              f"(NoLI {t1-t0:.0f}s, LRU {t2-t1:.0f}s, LFU {t3-t2:.0f}s, SLRU {t4-t3:.0f}s, Oracle {t5-t4:.0f}s)",
              flush=True)
    print(flush=True)

print("DONE", flush=True)
