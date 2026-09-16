# 랩미팅 피드백: "가장 오래된 것 n개 중에서 커버리지 짧은 걸 제거"할 때 n을 바꾸면 어떻게 되는지 스윕
# n=1이면 순수 LRU와 동일해야 함 (검증 포인트)
import glob
import sys
from parse_trace import parse_trace_multi
from build_segments import to_pages, build_segments, GROUP_SIZE
from mapping_cache_sim import SegmentIndex, sim_lru, sim_hybrid_lru_window

pattern = sys.argv[1] if len(sys.argv) > 1 else "homes-sample.blkparse"
paths = sorted(glob.glob(pattern))
if not paths:
    paths = [pattern]

events = parse_trace_multi(paths)
pages = to_pages(events)
segments = build_segments(pages, GROUP_SIZE)
seg_index = SegmentIndex(segments)
seg_lengths = {i: l for i, (s, l) in enumerate(seg_index.segments)}
all_page_ids = [p for (ts, p, rw) in pages]
seg_keys = [seg_index.find(p) for p in all_page_ids]
total = len(all_page_ids)
unique_pages = len(set(all_page_ids))

fracs = [0.001, 0.01, 0.05]
capacities = [max(int(unique_pages * f), 1) for f in fracs]
windows = [1, 2, 4, 8, 16, 32, 64, 128, 256, 512]

baseline = {c: sim_lru(seg_keys, c) / total for c in capacities}
print("capacity(%)         |" + "".join(f" {f*100:>9.1f}%" for f in fracs))
print("LI-LRU baseline     |" + "".join(f" {baseline[c]:10.4f}" for c in capacities))
print("-" * 70)
for w in windows:
    row = [sim_hybrid_lru_window(seg_keys, seg_lengths, c, window=w) / total for c in capacities]
    print(f"n(window)={w:5d}      |" + "".join(f" {v:10.4f}" for v in row))
