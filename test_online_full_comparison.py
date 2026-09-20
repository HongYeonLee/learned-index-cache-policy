# 시간 순서를 지키는 정확한 시뮬레이터로 NoLI vs LI 핵심 비교 재검증
import glob
import sys
import time
from parse_trace import parse_trace_multi
from online_sim import build_and_run, build_and_run_page_level, LiveSegmentIndex, PAGE_SECTORS, GROUP_SIZE

pattern = sys.argv[1] if len(sys.argv) > 1 else "homes-sample.blkparse"
paths = sorted(glob.glob(pattern))
if not paths:
    paths = [pattern]

t0 = time.time()
events = parse_trace_multi(paths)
print(f"전체 이벤트: {len(events)} (파싱 {time.time()-t0:.1f}초)")

unique_pages = len(set(lba // PAGE_SECTORS for (ts, lba, size, rw) in events))
print(f"유니크 페이지: {unique_pages}")
print()
print(f"{'capacity(%)':>12} | {'1.NoLI-LRU':>10} | {'2.LI-LRU':>10}")

for frac in [0.001, 0.005, 0.01, 0.03]:
    capacity = max(int(unique_pages * frac), 1)
    rh1, rt1 = build_and_run_page_level(events, capacity)
    ratio1 = rh1 / rt1 if rt1 else float("nan")
    rh2, rt2 = build_and_run(events, capacity)
    ratio2 = rh2 / rt2 if rt2 else float("nan")
    print(f"{frac*100:11.1f}% | {ratio1:10.4f} | {ratio2:10.4f}")
