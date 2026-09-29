# n(오래된 후보 개수) x (길이 비중, coldness 비중) 조합을 스윕
# eviction_score = w_len*shortness + w_cold*coldness, 제일 높은 후보를 제거
import glob
import sys
from parse_trace import parse_trace_multi
from build_segments import to_pages, build_segments, GROUP_SIZE
from mapping_cache_sim import SegmentIndex, sim_lru, sim_weighted_window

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
weight_ratios = [(0.1, 0.9), (0.3, 0.7), (0.5, 0.5), (0.7, 0.3), (0.9, 0.1)]  # (w_len, w_cold)

for c, f in zip(capacities, fracs):
    baseline = sim_lru(seg_keys, c) / total
    print(f"\n===== capacity={c} ({f*100:.1f}%), LI-LRU baseline={baseline:.4f} =====")
    header = "n(window)" + "".join(f" | len{wl:.1f}/cold{wc:.1f}" for wl, wc in weight_ratios)
    print(header)
    for w in windows:
        row = []
        for wl, wc in weight_ratios:
            hit = sim_weighted_window(seg_keys, seg_lengths, c, w, wl, wc) / total
            diff = hit - baseline
            row.append(f"{hit:.4f}({'+' if diff>=0 else ''}{diff:.4f})")
        print(f"{w:9d}" + "".join(f" | {v:>16}" for v in row))
