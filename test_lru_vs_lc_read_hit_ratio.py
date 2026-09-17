# LRU vs LC(Least Coverage) 비교를 진짜 read hit ratio 기준으로 재검증
import glob
import sys
from parse_trace import parse_trace_multi
from build_segments import to_pages, build_segments, GROUP_SIZE
from mapping_cache_sim import SegmentIndex, sim_lru_split_metrics, sim_coverage_evict_split_metrics

pattern = sys.argv[1] if len(sys.argv) > 1 else "homes-sample.blkparse"
paths = sorted(glob.glob(pattern))
if not paths:
    paths = [pattern]

events = parse_trace_multi(paths)
pages = to_pages(events)
segments = build_segments(pages, GROUP_SIZE)
seg_index = SegmentIndex(segments)
seg_lengths = {i: l for i, (s, l) in enumerate(seg_index.segments)}

seg_keys_rw = [(seg_index.find(p), rw) for (ts, p, rw) in pages]
unique_pages = len(set(p for (ts, p, rw) in pages))
r_total = sum(1 for (ts, p, rw) in pages if rw == "R")

print(f"read 이벤트 수: {r_total}")
print()
print(f"{'capacity(%)':>12} | {'LI-LRU read hit ratio':>22} | {'LI-LC read hit ratio':>21} | 차이")

for frac in [0.001, 0.01, 0.05]:
    capacity = max(int(unique_pages * frac), 1)
    rh_lru, rt_lru, wh_lru, wt_lru = sim_lru_split_metrics(seg_keys_rw, capacity, update_on_write=True)
    rh_lc, rt_lc, wh_lc, wt_lc = sim_coverage_evict_split_metrics(seg_keys_rw, seg_lengths, capacity)
    ratio_lru = rh_lru / rt_lru
    ratio_lc = rh_lc / rt_lc
    diff = ratio_lc - ratio_lru
    print(f"{frac*100:11.1f}% | {ratio_lru:22.4f} | {ratio_lc:21.4f} | {'+' if diff>=0 else ''}{diff:.4f}")
