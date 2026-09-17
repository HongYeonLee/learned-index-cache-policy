# 핵심 비교(No Learned Index vs Learned Index)를 진짜 read hit ratio 기준으로 재검증
import glob
import sys
from parse_trace import parse_trace_multi
from build_segments import to_pages, build_segments, GROUP_SIZE
from mapping_cache_sim import SegmentIndex, sim_lru_split_metrics

pattern = sys.argv[1] if len(sys.argv) > 1 else "homes-sample.blkparse"
paths = sorted(glob.glob(pattern))
if not paths:
    paths = [pattern]

events = parse_trace_multi(paths)
pages = to_pages(events)  # (ts, page_id, rw)
segments = build_segments(pages, GROUP_SIZE)
seg_index = SegmentIndex(segments)

page_keys_rw = [(p, rw) for (ts, p, rw) in pages]              # No Learned Index (페이지 단위)
seg_keys_rw = [(seg_index.find(p), rw) for (ts, p, rw) in pages]  # Learned Index (세그먼트 단위)

unique_pages = len(set(p for (ts, p, rw) in pages))
r_total = sum(1 for (ts, p, rw) in pages if rw == "R")

print(f"read 이벤트 수: {r_total}")
print()
print(f"{'capacity(%)':>12} | {'1.NoLI read hit ratio':>22} | {'2.LI read hit ratio':>20} | 차이")

for frac in [0.001, 0.01, 0.05]:
    capacity = max(int(unique_pages * frac), 1)
    rh_no, rt_no, wh_no, wt_no = sim_lru_split_metrics(page_keys_rw, capacity, update_on_write=True)
    rh_li, rt_li, wh_li, wt_li = sim_lru_split_metrics(seg_keys_rw, capacity, update_on_write=True)
    ratio_no = rh_no / rt_no
    ratio_li = rh_li / rt_li
    diff = ratio_li - ratio_no
    print(f"{frac*100:11.1f}% | {ratio_no:22.4f} | {ratio_li:20.4f} | {'+' if diff>=0 else ''}{diff:.4f}")
