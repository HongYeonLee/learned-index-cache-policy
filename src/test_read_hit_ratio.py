# 교수님 질문: write hit도 hit ratio에 들어가고 있었는데, read hit만 따로 재면 어떻게 되는가
import glob
import sys
from parse_trace import parse_trace_multi
from build_segments import to_pages, build_segments, GROUP_SIZE
from mapping_cache_sim import SegmentIndex, sim_lru, sim_lru_split_metrics

pattern = sys.argv[1] if len(sys.argv) > 1 else "homes-sample.blkparse"
paths = sorted(glob.glob(pattern))
if not paths:
    paths = [pattern]

events = parse_trace_multi(paths)
pages = to_pages(events)
segments = build_segments(pages, GROUP_SIZE)
seg_index = SegmentIndex(segments)

seg_keys_rw = [(seg_index.find(p), rw) for (ts, p, rw) in pages]
seg_keys = [k for (k, rw) in seg_keys_rw]
total = len(seg_keys_rw)
unique_pages = len(set(p for (ts, p, rw) in pages))

print(f"{'capacity(%)':>12} | {'기존(R+W 섞은) hit ratio':>24} | {'read hit ratio (write도 recency갱신)':>36} | {'read hit ratio (write는 recency 안갱신)':>38}")

for frac in [0.001, 0.01, 0.05]:
    capacity = max(int(unique_pages * frac), 1)
    old_mixed = sim_lru(seg_keys, capacity) / total

    rh1, rt1, wh1, wt1 = sim_lru_split_metrics(seg_keys_rw, capacity, update_on_write=True)
    read_ratio_w_updates = rh1 / rt1

    rh2, rt2, wh2, wt2 = sim_lru_split_metrics(seg_keys_rw, capacity, update_on_write=False)
    read_ratio_no_w_updates = rh2 / rt2

    print(f"{frac*100:11.1f}% | {old_mixed:24.4f} | {read_ratio_w_updates:36.4f} | {read_ratio_no_w_updates:38.4f}")

print()
print(f"write hit 비율 참고 (update_on_write=True 기준): write_hits/write_total = {wh1}/{wt1} = {wh1/wt1:.4f}")
