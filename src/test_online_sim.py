import glob
import sys
from parse_trace import parse_trace_multi
from online_sim import build_and_run

pattern = sys.argv[1] if len(sys.argv) > 1 else "homes-sample.blkparse"
paths = sorted(glob.glob(pattern))
if not paths:
    paths = [pattern]

import time
t0 = time.time()
events = parse_trace_multi(paths)
print(f"전체 이벤트: {len(events)} (파싱 {time.time()-t0:.1f}초)")

unique_pages = len(set(lba // 8 for (ts, lba, size, rw) in events))
print(f"유니크 페이지: {unique_pages}")

for frac in [0.01, 0.05, 0.10]:
    capacity = max(int(unique_pages * frac), 1)
    t0 = time.time()
    rh, rt = build_and_run(events, capacity)
    elapsed = time.time() - t0
    ratio = rh / rt if rt else float("nan")
    print(f"capacity={capacity} ({frac*100:.0f}%): read hit ratio = {rh}/{rt} = {ratio:.4f}  ({elapsed:.1f}초)")
