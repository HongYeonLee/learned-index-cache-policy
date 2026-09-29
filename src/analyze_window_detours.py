# window 방식이 순수 LRU와 "다른 선택"을 할 때(=detour), 그 선택이
# 실제로 hot한 길이 구간(2~4, 65~256)을 잘못 건드리는지, 아니면 진짜
# 차가운 구간(1, 5~64)을 제대로 골라내는지 확인 -> capacity별로 비교
import glob
import sys
import itertools
from collections import OrderedDict
from parse_trace import parse_trace_multi
from build_segments import to_pages, build_segments, GROUP_SIZE
from mapping_cache_sim import SegmentIndex

HOT_BUCKETS = [(2, 4), (65, 256)]


def is_hot(length_display):
    return any(lo <= length_display <= hi for lo, hi in HOT_BUCKETS)


def analyze(keys, seg_lengths, capacity, window=512):
    cache = OrderedDict()
    same_as_lru = 0
    detour = 0
    detour_hot = 0
    detour_cold = 0
    for k in keys:
        if k is None:
            continue
        if k in cache:
            cache.move_to_end(k)
        else:
            if len(cache) >= capacity:
                candidates = list(itertools.islice(cache.items(), window))
                lru_choice = candidates[0][0]
                victim = min(candidates, key=lambda kv: seg_lengths[kv[0]])[0]
                if victim == lru_choice:
                    same_as_lru += 1
                else:
                    detour += 1
                    length_display = seg_lengths[victim] + 1
                    if is_hot(length_display):
                        detour_hot += 1
                    else:
                        detour_cold += 1
                del cache[victim]
            cache[k] = True
    return same_as_lru, detour, detour_hot, detour_cold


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
unique_pages = len(set(all_page_ids))

print(f"{'capacity(%)':>12} | {'전체eviction':>12} | {'LRU와동일':>10} | {'detour':>8} | {'detour중hot':>10} | {'detour중cold':>11} | {'detour의 hot비율':>16}")
for frac in [0.05, 0.10]:
    capacity = max(int(unique_pages * frac), 1)
    same, detour, dhot, dcold = analyze(seg_keys, seg_lengths, capacity, window=512)
    total_evict = same + detour
    hot_ratio = dhot / detour if detour else 0
    print(f"{frac*100:11.1f}% | {total_evict:12d} | {same:10d} | {detour:8d} | {dhot:10d} | {dcold:11d} | {hot_ratio:16.4f}")
