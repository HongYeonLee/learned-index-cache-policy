import glob
import sys
import time
from parse_trace import parse_trace_multi
from online_sim import build_and_run, build_and_run_oracle, PAGE_SECTORS

pattern = sys.argv[1] if len(sys.argv) > 1 else "homes-sample.blkparse"
paths = sorted(glob.glob(pattern))
if not paths:
    paths = [pattern]

t0 = time.time()
events = parse_trace_multi(paths)
print(f"전체 이벤트: {len(events)} (파싱 {time.time()-t0:.1f}초)")

unique_pages = len(set(lba // PAGE_SECTORS for (ts, lba, size, rw) in events))
print(f"유니크 페이지: {unique_pages}")

for frac in [0.001, 0.005, 0.01, 0.03]:
    capacity = max(int(unique_pages * frac), 1)
    t0 = time.time()
    rh_lru, rt_lru = build_and_run(events, capacity)
    t1 = time.time()
    rh_o, rt_o = build_and_run_oracle(events, capacity)
    t2 = time.time()
    lru_ratio = rh_lru / rt_lru if rt_lru else float("nan")
    o_ratio = rh_o / rt_o if rt_o else float("nan")
    ok = "OK" if o_ratio >= lru_ratio - 1e-9 else "!! Oracle < LRU, 버그 의심"
    print(f"capacity={capacity} ({frac*100:.1f}%): LRU={lru_ratio:.4f} ({t1-t0:.1f}s)  Oracle={o_ratio:.4f} ({t2-t1:.1f}s)  {ok}")
