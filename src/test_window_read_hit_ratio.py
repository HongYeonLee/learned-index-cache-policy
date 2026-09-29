# LRU+LC(window, n=1~512) 비교를 진짜 read hit ratio 기준으로 재검증
import glob
import sys
from parse_trace import parse_trace_multi
from build_segments import to_pages, build_segments, GROUP_SIZE
from mapping_cache_sim import SegmentIndex, sim_lru_split_metrics, sim_hybrid_lru_window_split_metrics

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

fracs = [0.001, 0.01, 0.05, 0.10]
capacities = [max(int(unique_pages * f), 1) for f in fracs]
windows = [1, 2, 4, 8, 16, 32, 64, 128, 256, 512]

print(f"read 이벤트 수: {r_total}")
print()

baselines = {}
for c in capacities:
    rh, rt, wh, wt = sim_lru_split_metrics(seg_keys_rw, c, update_on_write=True)
    baselines[c] = rh / rt

header = "n(window)" + "".join(f" | cap={f*100:>4.1f}% " for f in fracs)
print(header)
print("        1(LRU)" + "".join(f" |   {baselines[c]:.4f}  " for c in capacities))
for w in windows:
    if w == 1:
        continue
    row = []
    for c in capacities:
        rh_w, rt_w, wh_w, wt_w = sim_hybrid_lru_window_split_metrics(seg_keys_rw, seg_lengths, c, window=w)
        ratio = rh_w / rt_w
        row.append(f"   {ratio:.4f}  ")
    print(f"{w:14d}" + "".join(f" | {v}" for v in row))
