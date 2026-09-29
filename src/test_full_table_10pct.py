# 4가지 정책 전체 비교, capacity 0.1%~10%까지, read hit ratio 기준
import glob
import sys
from parse_trace import parse_trace_multi
from build_segments import to_pages, build_segments, GROUP_SIZE
from mapping_cache_sim import (
    SegmentIndex,
    sim_lru_split_metrics,
    sim_hybrid_lru_window_split_metrics,
)

pattern = sys.argv[1] if len(sys.argv) > 1 else "homes-sample.blkparse"
paths = sorted(glob.glob(pattern))
if not paths:
    paths = [pattern]

events = parse_trace_multi(paths)
pages = to_pages(events)
segments = build_segments(pages, GROUP_SIZE)
seg_index = SegmentIndex(segments)
seg_lengths = {i: l for i, (s, l) in enumerate(seg_index.segments)}

page_keys_rw = [(p, rw) for (ts, p, rw) in pages]
seg_keys_rw = [(seg_index.find(p), rw) for (ts, p, rw) in pages]
unique_pages = len(set(p for (ts, p, rw) in pages))
r_total = sum(1 for (ts, p, rw) in pages if rw == "R")

print(f"read 이벤트 수: {r_total}")
print()
header = f"{'capacity(%)':>12} | {'1.NoLI-LRU':>10} | {'2.LI-LRU':>10} | {'3.LI-LRU+LC(w=64)':>19}"
print(header)

for frac in [0.001, 0.01, 0.05, 0.10]:
    capacity = max(int(unique_pages * frac), 1)

    rh1, rt1, wh1, wt1 = sim_lru_split_metrics(page_keys_rw, capacity, update_on_write=True)
    ratio1 = rh1 / rt1

    rh2, rt2, wh2, wt2 = sim_lru_split_metrics(seg_keys_rw, capacity, update_on_write=True)
    ratio2 = rh2 / rt2

    rh3, rt3, wh3, wt3 = sim_hybrid_lru_window_split_metrics(seg_keys_rw, seg_lengths, capacity, window=64)
    ratio3 = rh3 / rt3

    print(f"{frac*100:11.1f}% | {ratio1:10.4f} | {ratio2:10.4f} | {ratio3:19.4f}")
