# 교수님 질문: LRU의 recency를 write가 아니라 read 기준으로만 갱신하면 어떻게 되는가
import glob
import sys
from parse_trace import parse_trace_multi
from build_segments import to_pages, build_segments, GROUP_SIZE
from mapping_cache_sim import SegmentIndex, sim_lru, sim_lru_read_recency

pattern = sys.argv[1] if len(sys.argv) > 1 else "homes-sample.blkparse"
paths = sorted(glob.glob(pattern))
if not paths:
    paths = [pattern]

events = parse_trace_multi(paths)
pages = to_pages(events)  # (ts, page_id, rw)
segments = build_segments(pages, GROUP_SIZE)
seg_index = SegmentIndex(segments)

seg_keys_rw = [(seg_index.find(p), rw) for (ts, p, rw) in pages]  # (segment_id, R/W)
seg_keys = [k for (k, rw) in seg_keys_rw]  # 기존 방식(R+W 둘다 recency 갱신) 비교용

total = len(seg_keys_rw)
unique_pages = len(set(p for (ts, p, rw) in pages))

r_count = sum(1 for (ts, p, rw) in pages if rw == "R")
w_count = sum(1 for (ts, p, rw) in pages if rw == "W")
print(f"전체 이벤트: {total} (R={r_count}, W={w_count}, R비율={r_count/total*100:.1f}%)")
print()
print(f"{'capacity(%)':>12} | {'기존LRU(R+W 둘다 갱신)':>22} | {'read전용LRU':>14} | 차이")

for frac in [0.001, 0.01, 0.05]:
    capacity = max(int(unique_pages * frac), 1)
    baseline = sim_lru(seg_keys, capacity) / total
    read_only = sim_lru_read_recency(seg_keys_rw, capacity) / total
    diff = read_only - baseline
    print(f"{frac*100:11.1f}% | {baseline:22.4f} | {read_only:14.4f} | {'+' if diff>=0 else ''}{diff:.4f}")
